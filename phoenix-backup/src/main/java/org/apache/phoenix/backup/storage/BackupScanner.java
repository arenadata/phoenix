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

import java.io.IOException;
import java.util.*;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.*;
import org.apache.phoenix.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BackupScanner {

  private static final Logger LOG = LoggerFactory.getLogger(BackupScanner.class);

  private BackupScanner() {
  }

  public static List<BackupSummary> list(FileSystem fs, Path root, String tableFilter,
    Set<String> clusterSnapshots) throws IOException {
    String table = tableFilter == null ? null : SchemaUtil.normalizeFullTableName(tableFilter);
    List<BackupSummary> result = new ArrayList<>();
    for (FileStatus entry : fs.listStatus(root)) {
      if (!entry.isDirectory()) {
        continue;
      }
      BackupSummary summary = summarize(fs, root, entry.getPath().getName(), clusterSnapshots);
      if (table == null || summary.getTables().contains(table)) {
        result.add(summary);
      }
    }
    result.sort(Comparator.comparing(BackupSummary::getBackupId));
    return result;
  }

  private static BackupSummary summarize(FileSystem fs, Path root, String name,
    Set<String> clusterSnapshots) {
    Manifest manifest;
    try {
      manifest = ManifestIO.read(fs, new BackupLayout(root, name).manifest());
    } catch (BackupException e) {
      LOG.debug("{} under {} has no readable manifest: {}", name, root, e.getMessage());
      if (e.getCode() == BackupErrorCode.BACKUP_NOT_FOUND) {
        return new BackupSummary(name, BackupStatus.INCOMPLETE, null, Collections.emptyList(), null,
          null);
      }
      return new BackupSummary(name, unreadableStatus(e.getCode()), null, Collections.emptyList(),
        null, e.getCode());
    } catch (IllegalArgumentException e) {
      LOG.debug("{} under {} is not a backup folder: {}", name, root, e.getMessage());
      return new BackupSummary(name, BackupStatus.INCOMPLETE, null, Collections.emptyList(), null,
        null);
    }
    BackupOptions options = manifest.getOptions();
    List<String> tables = options == null || options.getTables() == null
      ? Collections.emptyList()
      : options.getTables();
    Set<StorageMode> storage = options == null ? null : options.getStorage();
    return new BackupSummary(name, status(manifest, clusterSnapshots), manifest.getCreatedAt(),
      tables, storage, null);
  }

  public static BackupStatus status(Manifest manifest, Set<String> clusterSnapshots) {
    return inClusterOnly(manifest) && !snapshotsInCluster(manifest, clusterSnapshots)
      ? BackupStatus.SNAPSHOTS_MISSING
      : BackupStatus.COMPLETE;
  }

  public static boolean inClusterOnly(Manifest manifest) {
    Set<StorageMode> storage =
      manifest.getOptions() == null ? null : manifest.getOptions().getStorage();
    return storage != null && !storage.contains(StorageMode.EXPORT);
  }

  private static BackupStatus unreadableStatus(BackupErrorCode code) {
    switch (code) {
      case BACKUP_CORRUPT:
        return BackupStatus.CORRUPT;
      case INCOMPATIBLE_VERSION:
        return BackupStatus.INCOMPATIBLE_VERSION;
      default:
        return BackupStatus.UNREADABLE;
    }
  }

  private static boolean snapshotsInCluster(Manifest manifest, Set<String> clusterSnapshots) {
    List<PhysicalTableEntry> entries =
      manifest.getPhysicalTables() == null ? Collections.emptyList() : manifest.getPhysicalTables();
    return entries.stream().map(PhysicalTableEntry::getSnapshot)
      .allMatch(clusterSnapshots::contains);
  }
}
