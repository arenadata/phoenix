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

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;

public class BackupIds {

  public static final String SNAPSHOT_PREFIX = "phx_bkp_";

  private static final DateTimeFormatter TIME =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
  private static final Pattern SAFE_ID = Pattern.compile("[A-Za-z0-9_.-]+");
  private static final String CURRENT_DIR = ".";
  private static final String PARENT_DIR = "..";

  private BackupIds() {
  }

  public static String newBackupId() {
    return TIME.format(Instant.now()) + "-"
      + String.format("%04x", ThreadLocalRandom.current().nextInt(0x10000));
  }

  public static String newOperationId() {
    return "op-" + newBackupId();
  }

  public static String safetyBackupId(String uniqueOperationId) {
    return "safety-" + uniqueOperationId;
  }

  /**
   * Operation ID with a part of the token of the restore. Two backup directories can have
   * operations with the same ID, but their snapshots are in one cluster and need different names.
   */
  public static String uniqueOperationId(String operationId, String token) {
    return operationId + "-" + token.split("-")[0];
  }

  public static boolean isSafeId(String id) {
    return id != null && SAFE_ID.matcher(id).matches() && !id.equals(CURRENT_DIR)
      && !id.equals(PARENT_DIR);
  }

  public static void validateBackupId(String backupId) throws BackupException {
    if (!isSafeId(backupId)) {
      throw new BackupException(BackupErrorCode.USAGE, backupId, "invalid backup ID",
        "give a backup ID as 'list' shows it");
    }
  }

  public static void validateOperationId(String operationId) throws BackupException {
    if (!isSafeId(operationId)) {
      throw new BackupException(BackupErrorCode.USAGE, operationId, "invalid operation ID",
        "pass --operation <id>");
    }
  }

  public static String importedSnapshotName(String backupSnapshot, String operationId) {
    return backupSnapshot + "_" + operationId;
  }

  public static String snapshotName(String backupId, String physicalTable,
    Set<String> existingNames) {
    String base = SNAPSHOT_PREFIX + backupId + "_" + physicalTable.replace(':', '_');
    String name = base;
    for (int n = 2; existingNames.contains(name); n++) {
      name = base + "_" + n;
    }
    existingNames.add(name);
    return name;
  }
}
