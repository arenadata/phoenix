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
package org.apache.phoenix.backup.backup;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.MetaTableAccessor;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.restore.RestoreTableLock;
import org.apache.phoenix.schema.LiteralTTLExpression;
import org.apache.phoenix.schema.PIndexState;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.TTLExpression;

/**
 * Checks that a supported object is in a state in which it can be backed up. The user can wait or
 * fix the object, then run the backup again.
 * @see UnsupportedObjects
 */
public class BackupPreconditions {

  public static void checkTable(PTable table) throws BackupException {
    if (table.getTransformingNewTable() != null) {
      throw transformInProgressError(table.getName().getString());
    }
  }

  public static void checkIndex(PTable index) throws BackupException {
    PIndexState state = index.getIndexState();
    if (state != PIndexState.ACTIVE) {
      throw BackupException.preconditionError(index.getName().getString(),
        "the index is " + state + ", not ACTIVE", "rebuild or drop the index");
    }
    checkTable(index);
  }

  public static void checkNotBeingRestored(TableDescriptor table) throws BackupException {
    if (RestoreTableLock.isBeingRestored(table)) {
      throw BackupException.conflictError(table.getTableName().getNameAsString(),
        "the table is being restored or cloned",
        "wait until that is finished. If it was interrupted, run resume for a restore, or drop the"
          + " table of a clone. Then back up again");
    }
  }

  /**
   * Refuses a table with local indexes right after a region split or merge. The new regions still
   * read the files of the old ones, until HBase compacts them. Phoenix divides the index rows in
   * these files between the regions, and it needs the old regions for that. A table made from a
   * snapshot doesn't have them: its local indexes lose rows, or its regions don't open at all.
   */
  public static void checkRegionsCompacted(Connection hbase, TableName table)
    throws IOException, BackupException {
    Scan regions = MetaTableAccessor.getScanForTableName(hbase.getConfiguration(), table);
    try (Table meta = hbase.getTable(TableName.META_TABLE_NAME);
      ResultScanner scanner = meta.getScanner(regions)) {
      for (Result row : scanner) {
        RegionInfo region = MetaTableAccessor.getRegionInfo(row);
        boolean isSplit = region != null && region.isSplit();
        if (isSplit || hasMergedRegions(row)) {
          String name = table.getNameAsString();
          throw BackupException.preconditionError(name,
            "regions of the table were just split or merged, and its local indexes would lose rows",
            "run major_compact '" + name + "' in the HBase shell, wait about 10 minutes until HBase"
              + " removes the old regions, then try again");
        }
      }
    }
  }

  /** HBase lists the old regions in the row of the merged one, until it removes them */
  private static boolean hasMergedRegions(Result metaRow) {
    return Arrays.stream(metaRow.rawCells()).map(CellUtil::cloneQualifier)
      .anyMatch(qualifier -> Bytes.startsWith(qualifier, HConstants.MERGE_QUALIFIER_PREFIX));
  }

  public static List<String> warnings(PTable t) {
    List<String> warnings = new ArrayList<>();
    String ttl = ttlWarning(t);
    if (ttl != null) {
      warnings.add(ttl);
    }
    return warnings;
  }

  public static boolean hasTtl(PTable pTable) {
    TTLExpression ttl = pTable.getTTLExpression();
    return ttl != null && !LiteralTTLExpression.TTL_EXPRESSION_NOT_DEFINED.equals(ttl)
      && !LiteralTTLExpression.TTL_EXPRESSION_FOREVER.equals(ttl);
  }

  public static String ttlWarning(PTable pTable) {
    if (!hasTtl(pTable)) {
      return null;
    }
    return pTable.getName().getString()
      + " has TTL: restored rows older than the TTL will not be visible";
  }

  public static BackupException transformInProgressError(String name) {
    return BackupException.preconditionError(name,
      "transform of this table is in progress", "wait for the transform to finish");
  }

  public static BackupException missingTableError(String pTable, Throwable e) {
    return new BackupException(BackupErrorCode.PRECONDITION_FAILED, pTable,
      "the HBase table does not exist", "check that the table was not dropped, then retry", e);
  }
}
