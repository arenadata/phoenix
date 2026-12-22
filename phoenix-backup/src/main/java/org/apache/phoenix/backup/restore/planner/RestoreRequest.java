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
package org.apache.phoenix.backup.restore.planner;

import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.util.SchemaUtil;

public class RestoreRequest {

  private final BackupLayout layout;
  private final String backupId;
  private final String table;
  private final NewIndexPolicy newIndexPolicy;

  public RestoreRequest(Path root, String id, String table, NewIndexPolicy newIndexPolicy)
    throws BackupException {
    BackupIds.validateBackupId(id);
    if (root == null || table == null || table.trim().isEmpty() || newIndexPolicy == null) {
      throw new BackupException(BackupErrorCode.USAGE, table, "invalid restore request",
        "specify backup root, table and new index policy");
    }
    this.layout = new BackupLayout(root, id);
    this.backupId = id;
    this.table = ObjectRef.normalizeFullName(table);
    this.newIndexPolicy = newIndexPolicy;
  }

  public static RestoreRequest of(Path root, RestorePlan plan) throws BackupException {
    return new RestoreRequest(root, plan.getBackupId(),
      SchemaUtil.getEscapedFullTableName(plan.getTable()), plan.getNewIndexPolicy());
  }

  public Path getBackupRoot() {
    return layout.backupDir().getParent();
  }

  public BackupLayout getLayout() {
    return layout;
  }

  public String getBackupId() {
    return backupId;
  }

  public String getTable() {
    return table;
  }

  public NewIndexPolicy getNewIndexPolicy() {
    return newIndexPolicy;
  }
}
