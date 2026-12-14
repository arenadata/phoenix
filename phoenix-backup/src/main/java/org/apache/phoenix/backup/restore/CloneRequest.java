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

import java.util.Collections;
import java.util.Map;

import org.apache.phoenix.thirdparty.com.google.common.base.MoreObjects;

public class CloneRequest {

  private String backupRootDir;
  private String backupId;
  private String sourceTable;
  private String targetTable;
  private Map<String, String> nameOverrides = Collections.emptyMap();
  private boolean dryRun;
  private String operationId;

  public String getBackupRootDir() {
    return backupRootDir;
  }

  public void setBackupRootDir(String backupRootDir) {
    this.backupRootDir = backupRootDir;
  }

  public String getBackupId() {
    return backupId;
  }

  public void setBackupId(String backupId) {
    this.backupId = backupId;
  }

  public String getSourceTable() {
    return sourceTable;
  }

  public void setSourceTable(String sourceTable) {
    this.sourceTable = sourceTable;
  }

  public String getTargetTable() {
    return targetTable;
  }

  public void setTargetTable(String targetTable) {
    this.targetTable = targetTable;
  }

  public Map<String, String> getNameOverrides() {
    return nameOverrides;
  }

  public void setNameOverrides(Map<String, String> nameOverrides) {
    this.nameOverrides = MoreObjects.firstNonNull(nameOverrides, Collections.emptyMap());
  }

  public boolean isDryRun() {
    return dryRun;
  }

  public void setDryRun(boolean dryRun) {
    this.dryRun = dryRun;
  }

  public String getOperationId() {
    return operationId;
  }

  public void setOperationId(String operationId) {
    this.operationId = operationId;
  }
}
