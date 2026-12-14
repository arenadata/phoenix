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

import java.util.ArrayList;
import java.util.List;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.schema.LiteralTTLExpression;
import org.apache.phoenix.schema.PIndexState;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.TTLExpression;
import org.apache.phoenix.util.CDCUtil;

public class BackupPreconditions {

  private BackupPreconditions() {
  }

  public static void checkRoot(PTable pTable) throws BackupException {
    String name = pTable.getName().getString();
    PTableType type = pTable.getType();
    if (type == PTableType.SYSTEM) {
      throw unsupportedError(name, "system tables can't be backed up", "name a user table");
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
    if (pTable.getTransformingNewTable() != null) {
      throw transformInProgressError(name);
    }
  }

  public static void checkIndex(PTable index) throws BackupException {
    String name = index.getName().getString();
    if (CDCUtil.isCDCIndex(index)) {
      throw unsupportedError(name, "tables with CDC are not supported",
        "drop the table's CDC before the backup");
    }
    PIndexState state = index.getIndexState();
    if (state != PIndexState.ACTIVE) {
      throw new BackupException(BackupErrorCode.PRECONDITION_FAILED, name,
        "the index is " + state + ", not ACTIVE", "rebuild or drop the index");
    }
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
      + " has TTL: restored rows older than the TTL are removed at the next major compaction";
  }

  public static BackupException transformInProgressError(String name) {
    return new BackupException(BackupErrorCode.PRECONDITION_FAILED, name,
      "transform of this table is in progress", "wait for the transform to finish");
  }

  private static BackupException unsupportedError(String name, String message, String nextStep) {
    return new BackupException(BackupErrorCode.UNSUPPORTED_OBJECT, name, message, nextStep);
  }
}
