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
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.backup.BackupExporter;
import org.apache.phoenix.backup.backup.SnapshotManager;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.storage.BackupLayout;

/**
 * Manages the snapshots that one restore needs, one for each HBase table. If the cluster still has
 * the snapshot of the backup, the restore uses it. If not, the snapshot is imported from the backup
 * under a name of its own, and deleted when the restore ends.
 */
class RestoreSnapshotManager {

  private final Admin admin;
  private final Configuration conf;
  private final RestorePlan plan;
  private final BackupLayout layout;
  private final Map<String, String> snapshots;
  private final BackupExporter exporter;

  RestoreSnapshotManager(RestoreContext context) {
    this.admin = context.getAdmin();
    this.conf = context.getConf();
    this.plan = context.getPlan();
    this.layout = context.getRequest().getLayout();
    this.snapshots = context.getBackupSnapshots();
    this.exporter = new BackupExporter(conf);
  }

  /** Does nothing if the snapshot is already there, because a killed restore imported it */
  void importSnapshot(Manifest manifest, String table) throws IOException, BackupException {
    String target = snapshots.get(table);
    if (SnapshotManager.find(admin, target) == null) {
      Path data = layout.backupDir().getFileSystem(conf).makeQualified(layout.dataDir());
      PhysicalTableEntry entry = entryOf(manifest, table);
      exporter.verify(entry, data);
      exporter.importSnapshot(entry.getSnapshot(), data, target);
    }
  }

  /** Checks that the snapshot is still the one from the backup, and returns its name in HBase */
  String verifySnapshot(Manifest manifest, String table) throws IOException, BackupException {
    String name = snapshots.get(table);
    BackupSnapshotChecker.checkInClusterSnapshot(plan.getBackupId(), entryOf(manifest, table),
      SnapshotManager.find(admin, name), System.currentTimeMillis());
    return name;
  }

  void verifySnapshots(Manifest manifest) throws IOException, BackupException {
    for (String table : plan.getSnapshots().keySet()) {
      verifySnapshot(manifest, table);
    }
  }

  private static PhysicalTableEntry entryOf(Manifest manifest, String table) {
    return manifest.getPhysicalTables().stream()
      .filter(entry -> table.equals(entry.getName())).findFirst()
      .orElseThrow(() -> new IllegalStateException("no snapshot of " + table + " in the backup"));
  }

  /** Only call when the restore or its rollback is done. Until then they can be needed again */
  void deleteImports() throws IOException {
    for (String table : plan.getImports()) {
      String name = snapshots.get(table);
      if (SnapshotManager.find(admin, name) != null) {
        admin.deleteSnapshot(name);
      }
    }
  }
}
