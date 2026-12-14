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
package org.apache.phoenix.backup.storage;

import java.util.List;
import java.util.Set;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.model.BackupStatus;
import org.apache.phoenix.backup.model.StorageMode;

public class BackupSummary {
  private final String backupId;
  private final BackupStatus status;
  private final String createdAt;
  private final List<String> tables;
  private final Set<StorageMode> storage;
  private final BackupErrorCode errorCode;

  BackupSummary(String backupId, BackupStatus status, String createdAt, List<String> tables,
    Set<StorageMode> storage, BackupErrorCode errorCode) {
    this.backupId = backupId;
    this.status = status;
    this.createdAt = createdAt;
    this.tables = tables;
    this.storage = storage;
    this.errorCode = errorCode;
  }

  public String getBackupId() {
    return backupId;
  }

  public BackupStatus getStatus() {
    return status;
  }

  public String getCreatedAt() {
    return createdAt;
  }

  public List<String> getTables() {
    return tables;
  }

  public Set<StorageMode> getStorage() {
    return storage;
  }

  public BackupErrorCode getErrorCode() {
    return errorCode;
  }
}
