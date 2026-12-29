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
import java.util.List;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.catalog.LiveCatalogReader;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.restore.planner.PhoenixTableDefinition;
import org.apache.phoenix.jdbc.PhoenixConnection;

/**
 * Compares the definition of a restored or cloned table with its backup: the type, the default
 * value and the HBase qualifier of every column, and the table properties.
 * <p>
 * Phoenix finds and decodes values by the definition. If it is wrong, all rows are still there and
 * the row counts match, but columns return wrong values or NULL.
 * @see SnapshotComparator
 */
class DefinitionComparator {

  private final LiveCatalogReader catalogReader;

  DefinitionComparator(PhoenixConnection connection, Admin admin) {
    this.catalogReader = new LiveCatalogReader(connection, admin);
  }

  /** Compares table and its indexes that were put back under their own names */
  void compare(TableBackup backup) throws IOException, BackupException {
    for (BackupObject object : backup.getObjects()) {
      compare(object.ref(), backup.getCells(), object.ref());
    }
  }

  void compare(ObjectRef backupObj, List<Cell> backupObjRows, ObjectRef restoreObj)
      throws IOException, BackupException {
    PhoenixTableDefinition restoreDef =
        new PhoenixTableDefinition(restoreObj, catalogReader.rowsOf(restoreObj));
    PhoenixTableDefinition backupDef = new PhoenixTableDefinition(backupObj, backupObjRows);
    if (restoreDef.isEmpty()) {
      // Someone dropped it meanwhile. The check of the indexes reports it
      return;
    }
    List<String> errors = backupDef.compareCopy(restoreDef, restoreObj.getFullName());
    if (!errors.isEmpty()) {
      throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, restoreObj.getFullName(),
          "the definition doesn't match the backup: " + String.join("; ", errors),
          "check who could change the table, then repeat the operation");
    }
  }
}
