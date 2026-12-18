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

public class BackupIds {

  public static final String SNAPSHOT_PREFIX = "phx_bkp_";

  private static final DateTimeFormatter TIME =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

  private BackupIds() {
  }

  public static String newBackupId() {
    return TIME.format(Instant.now()) + "-"
      + String.format("%04x", ThreadLocalRandom.current().nextInt(0x10000));
  }

  public static String newOperationId() {
    return "op-" + newBackupId();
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
