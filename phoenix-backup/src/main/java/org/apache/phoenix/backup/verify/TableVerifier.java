/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.phoenix.backup.verify;

import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.filter.FirstKeyOnlyFilter;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.phoenix.backup.backup.BackupPreconditions;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.compile.QueryPlan;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.jdbc.PhoenixStatement;
import org.apache.phoenix.mapreduce.index.IndexTool;
import org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.schema.PIndexState;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.TableNotFoundException;
import org.apache.phoenix.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

/**
 * Checks that a Phoenix table and its indexes are readable and consistent:
 * <ol>
 * <li>Phoenix reads as many rows as the physical HBase table holds</li>
 * <li>sample of rows reads without error</li>
 * <li>every global index matches the table row by row, checked with Phoenix IndexTool</li>
 * <li>every local index has as many rows as the table</li>
 * </ol>
 * IndexTool scans the table and each global index as MapReduce job. IndexTool also writes its
 * findings to the PHOENIX_INDEX_TOOL and PHOENIX_INDEX_TOOL_RESULT tables
 */
public class TableVerifier {

  private static final Logger LOG = LoggerFactory.getLogger(TableVerifier.class);

  public static final String INDEX_TOOL_OUTPUT_PREFIX = "phoenix-backup-indextool-";

  private static final int SAMPLE_ROWS = 100;
  private static final String NEXT_STEP_INDEX_TOOL =
    "see the log of the IndexTool job then verify again";

  private final PhoenixConnection connection;
  private final Configuration conf;

  public TableVerifier(PhoenixConnection connection, Configuration conf) {
    this.connection = connection;
    this.conf = conf;
  }

  public VerifyReport verify(String fullTableName) throws BackupException, SQLException {
    return verify(fullTableName, false);
  }

  public VerifyReport verifyCopy(String fullTableName) throws BackupException, SQLException {
    VerifyReport report = verify(fullTableName, true);
    if (!BackupPreconditions.hasTtl(TableLookup.requireNoCache(connection, report.getTable()))) {
      report.enable(VerifyReport.Setting.REQUIRE_EQUAL_COUNTS);
    }
    report.enable(VerifyReport.Setting.REQUIRE_ALL_INDEXES,
        VerifyReport.Setting.ALLOW_WRONG_LOCAL_INDEXES);
    return report;
  }

  private VerifyReport verify(String fullTableName, boolean isCopy)
      throws BackupException, SQLException {
    String name = ObjectRef.normalizeFullName(fullTableName);
    PTable pTable;
    try {
      pTable = TableLookup.requireNoCache(connection, name);
    } catch (TableNotFoundException e) {
      throw new BackupException(BackupErrorCode.PRECONDITION_FAILED, name, "table not found",
          "check the name: unquoted names are upper-cased", e);
    }
    if (pTable.getType() != PTableType.TABLE) {
      throw new BackupException(BackupErrorCode.UNSUPPORTED_OBJECT, name,
          "is a " + pTable.getType() + ", not a table", "verify the table it belongs to");
    }
    VerifyReport report = new VerifyReport();
    report.setTable(pTable.getName().getString());

    String from = from(pTable);
    report.setPhoenixRowCount(count("SELECT /*+ NO_INDEX */ COUNT(*) FROM " + from));
    report.setHbaseRowCount(hbaseRowCount(pTable));
    try {
      readSample(name, from);
    } catch (BackupException e) {
      if (!isCopy) {
        throw e;
      }
      report.addWarning(name + ": " + e.getReason());
    }

    List<PTable> indexes = new ArrayList<>(pTable.getIndexes());
    indexes.sort(Comparator.comparing(i -> i.getName().getString()));
    List<VerifyReport.IndexResult> results = new ArrayList<>();
    for (PTable index : indexes) {
      if (isVerifiable(index)) {
        results.add(verifyIndex(pTable, index));
      } else {
        report.skipIndex(index.getName().getString(), String.valueOf(index.getIndexState()));
      }
    }
    report.setIndexes(results);
    return report;
  }

  /** Only an active index is verified */
  static boolean isVerifiable(PTable index) {
    return index.getIndexState() == PIndexState.ACTIVE;
  }

  /** Checks one index of {@code dataTable}: IndexTool for global indexes, counts for local. */
  public VerifyReport.IndexResult verifyIndex(PTable dataTable, PTable index)
    throws BackupException {
    if (!isVerifiable(index)) {
      // IndexTool would make disabled index BUILDING, even only to verify it
      throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, index.getName().getString(),
        index.getName().getString() + " is " + index.getIndexState()
          + ", not ACTIVE, so it can't be verified",
        "rebuild the index, then verify again");
    }
    VerifyReport.IndexResult result = new VerifyReport.IndexResult();
    result.setIndex(index.getName().getString());
    result.setType(index.getIndexType().name());
    switch (index.getIndexType()) {
      case GLOBAL:
      case UNCOVERED_GLOBAL:
        setCounts(result, runIndexTool(dataTable, index, IndexTool.IndexVerifyType.ONLY, false));
        setExtraCount(result, runIndexTool(dataTable, index, IndexTool.IndexVerifyType.ONLY, true));
        return result;
      case LOCAL:
        return countLocalIndex(dataTable, index, result);
      default:
        throw new BackupException(BackupErrorCode.UNSUPPORTED_OBJECT, result.getIndex(),
          "cannot verify an index of type " + index.getIndexType(), "verify the table without it");
    }
  }

  /**
   * Rebuilds a global index from scratch: disables it, empties its HBase table, then rebuilds it
   * from the data table with IndexTool (-v AFTER), which makes it active again.
   */
  public void rebuildIndex(PTable dataTable, PTable index) throws BackupException {
    String name = index.getName().getString();
    if (index.getIndexType() == PTable.IndexType.LOCAL) {
      throw new BackupException(BackupErrorCode.UNSUPPORTED_OBJECT, name,
          "local indexes are not rebuilt here", "drop and recreate the index");
    }
    // Disabled, queries don't read the index while it is empty. IndexTool moves a disabled index
    // to BUILDING, maintained on writes but not read, and to ACTIVE once rebuilt
    try (Statement stmt = connection.createStatement()) {
      stmt.execute(
        "ALTER INDEX " + SchemaUtil.getEscapedArgument(index.getTableName().getString()) + " ON "
          + SchemaUtil.getEscapedFullTableName(dataTable.getName().getString()) + " DISABLE");
    } catch (SQLException e) {
      throw new BackupException(BackupErrorCode.INTERNAL, name,
        "cannot disable the index before the rebuild: " + e.getMessage(),
        "check the cluster is reachable, then rebuild again", e);
    }
    emptyIndexTable(name, TableName.valueOf(index.getPhysicalName().getBytes()));
    Counters counters = runIndexTool(dataTable, index, IndexTool.IndexVerifyType.AFTER, false);
    long missing =
      value(counters, PhoenixIndexToolJobCounters.AFTER_REBUILD_MISSING_INDEX_ROW_COUNT)
        + value(counters,
          PhoenixIndexToolJobCounters.AFTER_REBUILD_BEYOND_MAXLOOKBACK_MISSING_INDEX_ROW_COUNT);
    long invalid =
      value(counters, PhoenixIndexToolJobCounters.AFTER_REBUILD_INVALID_INDEX_ROW_COUNT)
        + value(counters,
          PhoenixIndexToolJobCounters.AFTER_REBUILD_BEYOND_MAXLOOKBACK_INVALID_INDEX_ROW_COUNT);
    if (missing != 0 || invalid != 0) {
      throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, name,
        "after the rebuild the index still has " + missing + " missing and " + invalid
          + " invalid rows",
        "drop and recreate the index");
    }
  }

  @VisibleForTesting
  void emptyIndexTable(String name, TableName pTableName) throws BackupException {
    Admin admin = null;
    try {
      admin = connection.getQueryServices().getAdmin();
      if (admin.isTableEnabled(pTableName)) {
        admin.disableTable(pTableName);
      }
      // truncate re-enables the table
      admin.truncateTable(pTableName, true);
    } catch (IOException | SQLException e) {
      throw new BackupException(BackupErrorCode.INTERNAL, name,
        "cannot empty the index table " + pTableName + " before the rebuild: " + e.getMessage(),
        "check that the table " + pTableName + " is enabled, then rebuild again", e);
    } finally {
      // closed apart: failed close doesn't undo the truncate
      if (admin != null) {
        try {
          admin.close();
        } catch (IOException e) {
          LOG.warn("Could not close the HBase admin", e);
        }
      }
    }
  }

  @VisibleForTesting
  static void setCounts(VerifyReport.IndexResult result, Counters counters) {
    result
      .setValid(value(counters, PhoenixIndexToolJobCounters.BEFORE_REBUILD_VALID_INDEX_ROW_COUNT));
    result.setMissing(
      value(counters, PhoenixIndexToolJobCounters.BEFORE_REBUILD_MISSING_INDEX_ROW_COUNT)
        + value(counters,
          PhoenixIndexToolJobCounters.BEFORE_REBUILD_BEYOND_MAXLOOKBACK_MISSING_INDEX_ROW_COUNT));
    result.setInvalid(
      value(counters, PhoenixIndexToolJobCounters.BEFORE_REBUILD_INVALID_INDEX_ROW_COUNT)
        + value(counters,
          PhoenixIndexToolJobCounters.BEFORE_REBUILD_BEYOND_MAXLOOKBACK_INVALID_INDEX_ROW_COUNT));
  }

  /** Copies into result the extra index rows that IndexTool found with -fi -v ONLY */
  @VisibleForTesting
  static void setExtraCount(VerifyReport.IndexResult result, Counters counters) {
    result.setExtra(
      value(counters, PhoenixIndexToolJobCounters.BEFORE_REPAIR_EXTRA_VERIFIED_INDEX_ROW_COUNT));
  }

  public static Path indexToolOutputBase(Configuration conf) throws IOException {
    return FileSystem.get(conf).makeQualified(new Path(conf.get("hadoop.tmp.dir", "/tmp")));
  }

  private VerifyReport.IndexResult countLocalIndex(PTable dataTable, PTable index,
    VerifyReport.IndexResult result) throws BackupException {
    String where = index.getIndexWhere();
    String filter = where == null || where.isEmpty() ? "" : " WHERE " + where;
    String from = from(dataTable);
    String viaIndex =
      "SELECT /*+ INDEX(T " + SchemaUtil.getEscapedArgument(index.getTableName().getString())
        + ") */ COUNT(*) FROM " + from + filter;
    try {
      long dataRows = count("SELECT /*+ NO_INDEX */ COUNT(*) FROM " + from + filter);
      try (Statement stmt = connection.createStatement()) {
        QueryPlan plan = stmt.unwrap(PhoenixStatement.class).optimizeQuery(viaIndex);
        if (!plan.getTableRef().getTable().getName().equals(index.getName())) {
          throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, result.getIndex(),
              "Phoenix does not use the local index to read the table",
              "drop and recreate the index");
        }
      }
      long indexRows = count(viaIndex);
      result.setValid(Math.min(dataRows, indexRows));
      result.setMissing(Math.max(0, dataRows - indexRows));
      result.setInvalid(Math.max(0, indexRows - dataRows));
      return result;
    } catch (SQLException e) {
      throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, result.getIndex(),
          "cannot read the table through the local index: " + e.getMessage(),
          "drop and recreate the index", e);
    }
  }

  @VisibleForTesting
  static Configuration indexToolConf(Configuration conf) {
    Configuration toolConf = new Configuration(conf);
    toolConf.set(QueryServices.SCHEMA_ATTRIB, "");
    return toolConf;
  }

  private Counters runIndexTool(PTable dataTable, PTable index,
    IndexTool.IndexVerifyType verifyType, boolean fromIndex) throws BackupException {
    String indexName = index.getName().getString();
    List<String> args = new ArrayList<>();
    String schema = dataTable.getSchemaName().getString();
    if (!schema.isEmpty()) {
      args.add("--schema=" + quoteIfNeeded(schema));
    }
    args.add("--data-table=" + quoteIfNeeded(dataTable.getTableName().getString()));
    args.add("--index-table=" + quoteIfNeeded(index.getTableName().getString()));
    args.add("-v");
    args.add(verifyType.getValue());
    String mode = (fromIndex ? "-fi " : "") + "-v " + verifyType.getValue();
    if (fromIndex) {
      args.add("-fi");
    }
    args.add("-runfg");
    Path output;
    try {
      output = new Path(indexToolOutputBase(conf), INDEX_TOOL_OUTPUT_PREFIX + UUID.randomUUID());
    } catch (IOException e) {
      throw new BackupException(BackupErrorCode.INTERNAL, indexName,
        "cannot choose an IndexTool output directory: " + e.getMessage(), NEXT_STEP_INDEX_TOOL, e);
    }
    args.add("-op");
    args.add(output.toString());
    IndexTool tool = new IndexTool();
    tool.setConf(indexToolConf(conf));
    LOG.info("Running IndexTool {}", args);
    try {
      int exitCode = tool.run(args.toArray(new String[0]));
      if (exitCode != 0 || tool.getJob() == null) {
        throw new BackupException(BackupErrorCode.INTERNAL, indexName,
          "IndexTool " + mode + " failed (exit code " + exitCode + ")", NEXT_STEP_INDEX_TOOL);
      }
      Counters counters = tool.getJob().getCounters();
      LOG.info("IndexTool {} of {}: {}", mode, indexName, counters);
      return counters;
    } catch (BackupException e) {
      throw e;
    } catch (Exception e) {
      throw new BackupException(BackupErrorCode.INTERNAL, indexName,
        "IndexTool " + mode + " failed: " + e.getMessage(), NEXT_STEP_INDEX_TOOL, e);
    } finally {
      deleteQuietly(output);
    }
  }

  private long hbaseRowCount(PTable table) throws SQLException {
    Scan scan = new Scan();
    scan.addFamily(SchemaUtil.getEmptyColumnFamily(table));
    scan.setFilter(new FirstKeyOnlyFilter());
    scan.setCacheBlocks(false);
    scan.setCaching(1000);
    long rows = 0;
    try (Table t = connection.getQueryServices().getTable(table.getPhysicalName().getBytes());
      ResultScanner scanner = t.getScanner(scan)) {
      Result r = scanner.next();
      while (r != null) {
        rows++;
        r = scanner.next();
      }
    } catch (IOException e) {
      throw new SQLException("cannot scan " + table.getPhysicalName() + ": " + e.getMessage(), e);
    }
    return rows;
  }

  private void readSample(String table, String from) throws SQLException, BackupException {
    // sanity check that rows can be read with no index read
    String sql = "SELECT /*+ NO_INDEX */ * FROM " + from + " LIMIT " + SAMPLE_ROWS;
    try (Statement stmt = connection.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
      int columns = rs.getMetaData().getColumnCount();
      while (rs.next()) {
        for (int c = 1; c <= columns; c++) {
          try {
            rs.getObject(c);
          } catch (SQLException | RuntimeException e) {
            throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, table,
              "cannot read column " + rs.getMetaData().getColumnName(c) + ": " + e.getMessage(),
              "check that the type of the column matches its data", e);
          }
        }
      }
    }
  }

  private long count(String sql) throws SQLException {
    try (Statement stmt = connection.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  /** Applies alias T that the local index hint refers to. */
  private static String from(PTable table) {
    return SchemaUtil.getEscapedTableName(table.getSchemaName().getString(),
      table.getTableName().getString()) + " T";
  }

  private static String quoteIfNeeded(String name) {
    return name.equals(name.toUpperCase()) ? name : SchemaUtil.getEscapedArgument(name);
  }

  private static long value(Counters counters, PhoenixIndexToolJobCounters counter) {
    return counters.findCounter(counter).getValue();
  }

  private void deleteQuietly(Path dir) {
    try {
      dir.getFileSystem(conf).delete(dir, true);
    } catch (IOException e) {
      LOG.warn("Could not delete the IndexTool output {}", dir, e);
    }
  }
}
