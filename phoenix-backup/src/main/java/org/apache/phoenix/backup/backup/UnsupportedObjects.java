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

import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.types.PLong;
import org.apache.phoenix.schema.types.PSmallint;
import org.apache.phoenix.util.CDCUtil;

/**
 * Refuses objects that the tool can't back up or restore in any state
 */
public class UnsupportedObjects {

  public static void checkTable(PTable pTable) throws BackupException {
    String name = pTable.getName().getString();
    PTableType type = pTable.getType();
    if (type == PTableType.SYSTEM) {
      throw unsupportedError(name, "system tables can't be backed up", "name user table");
    }
    if (type == PTableType.VIEW) {
      throw unsupportedError(name, "views can't be backup roots, name the base table",
        "backup the view's base table");
    }
    if (type == PTableType.INDEX) {
      throw unsupportedError(name, "name the data table instead of the index",
        "backup the index's table: its indexes are included");
    }
    if (type == PTableType.CDC) {
      throw unsupportedError(name, "CDC objects are not supported",
        "backup the data table after dropping its CDC");
    }
    if (pTable.isTransactional()) {
      throw unsupportedError(name, "transactional tables are not supported",
        "use HBase snapshots directly");
    }
  }

  public static void checkIndex(PTable index) throws BackupException {
    String name = index.getName().getString();
    if (CDCUtil.isCDCIndex(index)) {
      throw unsupportedError(name, "tables with CDC are not supported",
        "drop the table's CDC before the backup");
    }
    if (
      index.getType() != PTableType.INDEX || (index.getIndexType() != PTable.IndexType.LOCAL
        && index.getIndexType() != PTable.IndexType.GLOBAL
        && index.getIndexType() != PTable.IndexType.UNCOVERED_GLOBAL)
    ) {
      throw unsupportedError(name, "unsupported index kind", "drop the index before the backup");
    }
    if (index.getIndexType() == PTable.IndexType.LOCAL) {
      if (
        index.getViewIndexId() == null || (index.getviewIndexIdType() != PSmallint.INSTANCE
          && index.getviewIndexIdType() != PLong.INSTANCE)
      ) {
        throw unsupportedError(name, "missing or unsupported local index ID or type",
          "check the local index catalog definition");
      }
    }
  }

  private static BackupException unsupportedError(String name, String message, String nextStep) {
    return new BackupException(BackupErrorCode.UNSUPPORTED_OBJECT, name, message, nextStep);
  }
}
