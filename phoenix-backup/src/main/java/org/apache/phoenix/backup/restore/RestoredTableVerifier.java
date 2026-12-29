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
package org.apache.phoenix.backup.restore;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.verify.TableVerifier;
import org.apache.phoenix.backup.verify.VerifyReport;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Checks a restored table before clients may write to it, and rebuilds its indexes.
 */
class RestoredTableVerifier {

  private static final Logger LOG = LoggerFactory.getLogger(RestoredTableVerifier.class);

  private final PhoenixConnection connection;
  private final Admin admin;
  private final RestorePlan plan;
  private final String id;
  private final RestoreTableLock tableLock;
  private final SnapshotComparator snapshotComparator;
  private final DefinitionComparator definitionComparator;
  private final TableVerifier verifier;
  private final RestoreSession session;
  private final TableOwnerChecker owners;
  private final TableBackup backup;
  private final TableBackup safety;
  private final Map<String, BackupObject> objects;

  /** @param safety null if there was no table before the restore */
  RestoredTableVerifier(RestoreContext context, RestoreSession session, TableOwnerChecker owners,
    TableBackup backup, @Nullable TableBackup safety) {
    this.connection = context.getConnection();
    this.admin = context.getAdmin();
    this.plan = context.getPlan();
    this.id = context.getOperationId();
    this.tableLock = context.getTableLock();
    this.snapshotComparator = context.getSnapshotComparator();
    this.definitionComparator = new DefinitionComparator(connection, admin);
    this.verifier = new TableVerifier(connection, context.getConf());
    this.session = session;
    this.owners = owners;
    this.backup = backup;
    this.safety = safety;
    this.objects = backup.getObjects().stream()
      .collect(Collectors.toMap(object -> object.ref().getFullName(), Function.identity()));
  }

  /**
   * Checks the restored table while it is still read-only: its definition, row counts and indexes,
   * then every cell against the snapshots. A global index that doesn't match its table is rebuilt
   * once.
   */
  VerificationResult verify() throws IOException, SQLException, BackupException {
    definitionComparator.compare(backup);
    Set<String> indexes = new HashSet<>(objects.keySet());
    indexes.remove(plan.getTable());

    VerifyReport report = verifier.verifyCopy(SchemaUtil.getEscapedFullTableName(plan.getTable()));
    // Clients may already create indexes on the restored table
    report.addRequiredIndexes(indexes);
    report.enable(VerifyReport.Setting.ONLY_REQUIRED_INDEXES);
    rebuildMismatchedIndexes(report);
    if (!report.passed()) {
      throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, plan.getTable(),
        "restored data or index set failed verification " + report.errors(),
        "inspect restore status");
    }
    compareWithSnapshots();
    List<String> warnings = new ArrayList<>(report.warnings());
    long cacheTime = clientCacheTime();
    if (cacheTime > 0) {
      // We can't clear the cache of the clients, only warn about it
      warnings.add(clientCacheWarning(cacheTime));
    }
    return VerificationResult.passed(report, warnings);
  }

  private void compareWithSnapshots() throws IOException, BackupException {
    for (Map.Entry<String, String> entry : backup.getSnapshots().entrySet()) {
      String name = entry.getKey();
      checkReadOnly(name);
      // A rebuilt index is checked against its table instead
      if (!owners.isRebuilt(name)) {
        snapshotComparator.compare(name, entry.getValue());
      }
    }
  }

  private void checkReadOnly(String name) throws IOException, BackupException {
    if (!admin.getDescriptor(TableName.valueOf(name)).isReadOnly()) {
      throw BackupException.conflictError(plan.getTable(),
        "restored table is writable during verification: " + name,
        "check restore status");
    }
  }

  /**
   * How long clients may use a definition of the table without asking the server. They remember the
   * one from before the restore, so its setting counts too.
   */
  private long clientCacheTime() throws SQLException {
    long restored =
      TableLookup.requireNoCache(connection, plan.getTable()).getUpdateCacheFrequency();
    List<Cell> previousCells = safety == null ? Collections.emptyList() : safety.getCells();
    Long before = CatalogRows.headerLong(previousCells, objects.get(plan.getTable()).ref(),
      PhoenixDatabaseMetaData.UPDATE_CACHE_FREQUENCY);
    return before == null ? restored : Math.max(before, restored);
  }

  private String clientCacheWarning(long cacheTime) {
    String period = cacheTime == Long.MAX_VALUE
      ? "until they are restarted"
      : "for up to " + TimeUnit.MILLISECONDS.toSeconds(cacheTime) + " seconds";
    return "clients can use the old definition of " + plan.getTable() + " " + period
      + " (UPDATE_CACHE_FREQUENCY). Their writes can miss the restored indexes and columns"
      + " without an error. Restart them before they write again";
  }

  /**
   * A backup taken under writes can have an index a few rows apart from its table. The table is
   * read-only here, so such an index is rebuilt from it once, as clone does.
   */
  private void rebuildMismatchedIndexes(VerifyReport report)
    throws IOException, SQLException, BackupException {
    List<VerifyReport.IndexResult> results = new ArrayList<>();
    for (VerifyReport.IndexResult idxResult : report.getIndexes()) {
      String index = idxResult.getIndex();
      BackupObject object = objects.get(index);
      boolean canBeRebuilt = object != null && !idxResult.isLocal();
      if (!idxResult.passed() && canBeRebuilt) {
        LOG.warn(
          "Restore {}: index {} doesn't match the table ({} missing, {} invalid, {} extra"
            + " rows), rebuilding it",
          id, index, idxResult.getMissing(), idxResult.getInvalid(), idxResult.getExtra());
        rebuildIndex(object);
        PTable table = TableLookup.requireNoCache(connection, plan.getTable());
        idxResult = verifier.verifyIndex(table, TableLookup.requireNoCache(connection, index));
        idxResult.setRebuilt(true);
      }
      results.add(idxResult);
    }
    report.setIndexes(results);
  }

  /** Fills an index again from the rows of its table */
  private void rebuildIndex(BackupObject index) throws IOException, SQLException, BackupException {
    session.markIndexRebuilt(index.getPhysicalTable());
    TableName table = TableName.valueOf(index.getPhysicalTable());
    // Only the index table accepts writes meanwhile, clients can't change the table itself
    tableLock.allowWrites(table);
    verifier.rebuildIndex(TableLookup.requireNoCache(connection, plan.getTable()),
      TableLookup.requireNoCache(connection, index.ref().getFullName()));
    tableLock.lockTable(table);
  }
}
