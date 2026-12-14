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
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.phoenix.backup.catalog.CatalogReader;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.catalog.LiveCatalogReader;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.BackupSet;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.schema.PIndexState;

/**
 * Captures the SYSTEM.CATALOG rows of backup objects, read after the data snapshots, and checks
 * that no object changed since it was resolved before them.
 */
public class MetadataCapture {

  private final Connection connection;
  private final TableName catalogTable;

  public MetadataCapture(Connection connection, TableName catalogTable) {
    this.connection = connection;
    this.catalogTable = catalogTable;
  }

  /**
   * @return the catalog cells of every object of {@code set}, object by object in set order
   * @throws BackupException {@code DDL_DURING_BACKUP} naming the first object that changed
   */
  public List<Cell> capture(BackupSet set) throws BackupException, IOException {
    List<Cell> cells = new ArrayList<>();
    try (CatalogReader reader = new LiveCatalogReader(connection, catalogTable)) {
      for (BackupObject obj : set.getObjects()) {
        List<Cell> rows = reader.rowsOf(obj.ref());
        checkUnchanged(obj, rows, indexNames(set, obj));
        cells.addAll(rows);
      }
    }
    return cells;
  }

  /**
   * Checks the captured rows against what was resolved. Check that object exists, metadata version,
   * DDL changes.
   */
  static void checkUnchanged(BackupObject obj, List<Cell> rows, Set<String> indexNames)
    throws BackupException {
    ObjectRef ref = obj.ref();
    if (rows.isEmpty()) {
      throw ddlError(obj, "dropped during the backup");
    }
    Long seqNum = CatalogRows.headerLong(rows, ref, PhoenixDatabaseMetaData.TABLE_SEQ_NUM);
    if (seqNum == null || seqNum != obj.getTableSeqNum()) {
      throw ddlError(obj, "metadata version changed from " + obj.getTableSeqNum() + " to " + seqNum
        + " during the backup");
    }
    Long lastDdl = CatalogRows.headerLong(rows, ref, PhoenixDatabaseMetaData.LAST_DDL_TIMESTAMP);
    if (!Objects.equals(lastDdl, obj.getLastDdlTimestamp())) {
      throw ddlError(obj, "changed by DDL during the backup");
    }
    if (obj.getType() == ObjectKind.INDEX) {
      byte[] state = CatalogRows.headerBytes(rows, ref, PhoenixDatabaseMetaData.INDEX_STATE);
      String now = state == null || state.length == 0
        ? null
        : PIndexState.fromSerializedValue(state[0]).name();
      if (!Objects.equals(now, obj.getIndexState())) {
        throw ddlError(obj,
          "index state changed from " + obj.getIndexState() + " to " + now + " during the backup");
      }
    }
    if (obj.getType() == ObjectKind.TABLE) {
      Set<String> links = CatalogRows.indexLinkNames(rows, ref);
      Set<String> expected = new TreeSet<>(indexNames);
      if (!links.equals(expected)) {
        throw ddlError(obj, "indexes changed during the backup: " + expected + " became " + links);
      }
    }
  }

  private static Set<String> indexNames(BackupSet set, BackupObject table) {
    Set<String> names = new TreeSet<>();
    if (table.getType() == ObjectKind.TABLE) {
      for (BackupObject obj : set.getObjects()) {
        if (obj.getType() == ObjectKind.INDEX && Objects.equals(obj.getParentId(), table.getId())) {
          names.add(obj.getName());
        }
      }
    }
    return names;
  }

  private static BackupException ddlError(BackupObject o, String message) {
    return new BackupException(BackupErrorCode.DDL_DURING_BACKUP, o.ref().getFullName(), message,
      "retry when no DDL runs on this table");
  }
}
