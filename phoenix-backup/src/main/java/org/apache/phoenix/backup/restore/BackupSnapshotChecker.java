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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.phoenix.backup.backup.BackupExporter;
import org.apache.phoenix.backup.backup.SnapshotManager;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.StorageMode;

/**
 * Checks that the snapshots of a backup can still be used, for both clone and restore. They can be
 * in the cluster, in the export, or in both.
 */
public class BackupSnapshotChecker {

  private final Admin admin;
  private final Configuration conf;

  public BackupSnapshotChecker(Admin admin, Configuration conf) {
    this.admin = admin;
    this.conf = conf;
  }

  /** Finds the snapshots of these tables and indexes in the manifest */
  public static List<PhysicalTableEntry> snapshots(Manifest manifest, List<BackupObject> objects)
    throws BackupException {
    Set<String> neededTables = new LinkedHashSet<>();
    for (BackupObject o : objects) {
      if (!o.isLocalIndex()) {
        neededTables.add(o.getPhysicalTable());
      }
    }
    List<PhysicalTableEntry> snapshots = new ArrayList<>();
    if (manifest.getPhysicalTables() != null) {
      for (PhysicalTableEntry e : manifest.getPhysicalTables()) {
        if (neededTables.remove(e.getName())) {
          snapshots.add(e);
        }
      }
    }
    if (!neededTables.isEmpty()) {
      String table = neededTables.iterator().next();
      throw BackupException.corruptError(table,
        "the manifest of backup " + manifest.getBackupId() + " lists no snapshot of " + table);
    }
    return snapshots;
  }

  /**
   * Checks the snapshots before a clone or a restore.
   * @param useClusterSnapshots false if the backup is from another cluster
   * @return the snapshots to import from the export, because the cluster doesn't have them
   */
  public List<PhysicalTableEntry> requireSnapshotImport(Manifest manifest,
    List<PhysicalTableEntry> snapshots, Path dataDir, boolean useClusterSnapshots)
    throws BackupException {
    if (!useClusterSnapshots && !manifest.getOptions().getStorage().contains(StorageMode.EXPORT)) {
      throw BackupException.preconditionError(manifest.getBackupId(),
        "in-cluster snapshots belong to another or unknown source cluster,"
          + " so they can't be used on this cluster",
        "use an exported backup");
    }
    Map<String, SnapshotDescription> inClusterSnapshots =
      useClusterSnapshots ? snapshotsInCluster(snapshots) : Collections.emptyMap();
    List<PhysicalTableEntry> imports = new ArrayList<>();
    long now = System.currentTimeMillis();
    if (manifest.getOptions().getStorage().contains(StorageMode.EXPORT)) {
      BackupExporter exporter = new BackupExporter(conf);
      for (PhysicalTableEntry e : snapshots) {
        SnapshotDescription found = inClusterSnapshots.get(e.getSnapshot());
        if (!isBackupSnapshot(e, found) || isExpired(found, now)) {
          exporter.verify(e, dataDir);
          imports.add(e);
        }
      }
      if (!imports.isEmpty()) {
        exporter.checkClusterAccess(FsAction.WRITE);
      }
    } else {
      for (PhysicalTableEntry e : snapshots) {
        checkInClusterSnapshot(manifest.getBackupId(), e, inClusterSnapshots.get(e.getSnapshot()),
          now);
      }
    }
    return imports;
  }

  static void checkInClusterSnapshot(String backupId, PhysicalTableEntry e,
    SnapshotDescription found, long now) throws BackupException {
    if (found == null) {
      throw BackupException.corruptError(e.getSnapshot(), "snapshot " + e.getSnapshot() + " of "
        + e.getName() + " (backup " + backupId + ") is not in the cluster");
    }
    if (!isBackupSnapshot(e, found)) {
      throw BackupException.corruptError(e.getSnapshot(),
        "snapshot " + e.getSnapshot() + " in the cluster is of " + found.getTableName()
          + " taken at " + Instant.ofEpochMilli(found.getCreationTime()) + ", but backup "
          + backupId + " took it of " + e.getName() + " at " + e.getSnapshotTime());
    }
    if (isExpired(found, now)) {
      throw SnapshotManager.expiredError(e.getSnapshot(), found.getTtl(), found.getCreationTime());
    }
  }

  static boolean isExpired(SnapshotDescription snapshot, long now) {
    return SnapshotDescriptionUtils.isExpiredSnapshot(snapshot.getTtl(), snapshot.getCreationTime(),
      now);
  }

  static boolean isBackupSnapshot(PhysicalTableEntry entry, SnapshotDescription snapshot) {
    return snapshot != null && snapshot.getTableName().equals(TableName.valueOf(entry.getName()))
      && Instant.ofEpochMilli(snapshot.getCreationTime()).toString()
        .equals(entry.getSnapshotTime());
  }

  private Map<String, SnapshotDescription> snapshotsInCluster(List<PhysicalTableEntry> snapshots)
    throws BackupException {
    Pattern names = Pattern.compile(
      snapshots.stream().map(e -> Pattern.quote(e.getSnapshot())).collect(Collectors.joining("|")));
    try {
      return admin.listSnapshots(names).stream()
        .collect(Collectors.toMap(SnapshotDescription::getName, Function.identity()));
    } catch (IOException e) {
      throw BackupException.internalError(null, "cannot list snapshots: " + e.getMessage(),
        "check that the cluster is reachable, then plan again", e);
    }
  }
}
