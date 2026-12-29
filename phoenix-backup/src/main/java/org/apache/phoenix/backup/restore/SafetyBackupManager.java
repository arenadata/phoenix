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
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.client.SnapshotType;
import org.apache.phoenix.backup.backup.BackupService;
import org.apache.phoenix.backup.backup.BackupSetResolver;
import org.apache.phoenix.backup.backup.SnapshotManager;
import org.apache.phoenix.backup.catalog.CellsFile;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.BackupSet;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.restore.planner.PhoenixCatalogState;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestoreRequest;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.util.SchemaUtil;

/**
 * Takes and reads the safety backup of one restore: the table as it was right before the restore
 * replaced it. A rollback puts this copy back.
 * <p>
 * It must hold exactly the table and indexes that the plan was made for, saved while they were
 * offline. {@link BackupReader} reads the other backup, the one that the user wants to restore.
 */
class SafetyBackupManager {

  private static final String NEXT_STEP = "check the safety backup before dropping metadata";

  private final PhoenixConnection connection;
  private final Configuration conf;
  private final Admin admin;
  private final RestoreRequest request;
  private final RestorePlan plan;
  private final String operationId;
  private final String safetyBackupId;
  private final BackupSetResolver backupSetResolver;
  private final BackupService backupService;

  SafetyBackupManager(RestoreContext context) {
    this.connection = context.getConnection();
    this.conf = context.getConf();
    this.admin = context.getAdmin();
    this.request = context.getRequest();
    this.plan = context.getPlan();
    this.operationId = context.getOperationId();
    this.safetyBackupId = context.getSafetyBackupId();
    this.backupSetResolver = new BackupSetResolver(connection);
    this.backupService = new BackupService(connection, conf);
  }

  /**
   * Forgets the safety backup of a killed attempt, so that {@link #create()} takes a new one.
   * Somebody could have written to the table since then. Only call before the first change of the
   * table: later its old state is only in the safety backup.
   */
  void discardUnconfirmed() throws IOException {
    // Without the manifest it counts as unfinished
    Path manifest = new BackupLayout(request.getBackupRoot(), safetyBackupId).manifest();
    manifest.getFileSystem(conf).delete(manifest, false);
  }

  /** Called when all tables are offline, and before the first change of them */
  TableBackup create() throws IOException, SQLException, BackupException {
    String table = SchemaUtil.getEscapedFullTableName(plan.getTable());
    BackupSet set = backupSetResolver.resolve(Collections.singletonList(table));
    // DROP INDEX can leave the parent's PTable DDL time different from its raw header.
    // Compare PTable with PTable and let MetadataCapture compare catalog with catalog.
    BackupObject root = set.getObjects().get(0);
    PhoenixCatalogState expected = plan.getPhoenixStates().get(plan.getTable());
    if (!Objects.equals(root.getLastDdlTimestamp(), expected.getLastDdlTimestamp())) {
      throw BackupException.conflictError(plan.getTable(), "live table changed after planning",
        NEXT_STEP);
    }

    root.setLastDdlTimestamp(expected.getCatalogLastDdlTimestamp());
    checkMatchesPlan(set);
    backupService.createSafetyBackup(request.getBackupRoot(), operationId, safetyBackupId,
      set, admin);
    return load();
  }

  TableBackup load() throws IOException, BackupException {
    BackupLayout layout = new BackupLayout(request.getBackupRoot(), safetyBackupId);
    FileSystem fs = layout.backupDir().getFileSystem(conf);
    Manifest manifest = ManifestIO.read(fs, layout.manifest());
    List<Cell> cells =
      CellsFile.readChecked(fs, layout, manifest, "check the safety backup before continuing");
    Map<String, String> snapshots = manifest.getPhysicalTables().stream()
      .collect(Collectors.toMap(PhysicalTableEntry::getName, PhysicalTableEntry::getSnapshot));
    TableBackup saved = new TableBackup(manifest, manifest.getObjects(), cells, snapshots);
    verifySnapshots(manifest);
    return saved;
  }

  /** A rollback needs these snapshots, so it checks them before it touches the table */
  void checkSnapshots(TableBackup safety) throws IOException, BackupException {
    verifySnapshots(safety.getManifest());
  }

  private void checkMatchesPlan(BackupSet set) throws BackupException {
    Set<String> missing = new HashSet<>();
    plan.getPhoenixStates().forEach((name, state) -> {
      if (state.isPresent()) {
        missing.add(name);
      }
    });
    for (BackupObject object : set.getObjects()) {
      String name = object.ref().getFullName();
      boolean isPlanned = missing.remove(name);
      if (!isPlanned || !isSameDefinition(object, plan.getPhoenixStates().get(name))) {
        throw BackupException.conflictError(name, "live definition differs from the restore plan",
          NEXT_STEP);
      }
    }
    if (!missing.isEmpty()) {
      throw BackupException.conflictError(plan.getTable(), missing + " disappeared since planning",
        NEXT_STEP);
    }
  }

  private static boolean isSameDefinition(BackupObject object, PhoenixCatalogState planned) {
    return planned.getPhysicalTable().equals(object.getPhysicalTable())
      && planned.getSequence() == object.getTableSeqNum()
      && Objects.equals(planned.getCatalogLastDdlTimestamp(), object.getLastDdlTimestamp());
  }

  private void verifySnapshots(Manifest manifest) throws IOException, BackupException {
    for (PhysicalTableEntry entry : manifest.getPhysicalTables()) {
      SnapshotDescription snapshot = SnapshotManager.find(admin, entry.getSnapshot());
      BackupSnapshotChecker.checkInClusterSnapshot(manifest.getBackupId(), entry, snapshot,
        System.currentTimeMillis());
      if (snapshot.getType() != SnapshotType.DISABLED) {
        throw BackupException.conflictError(entry.getName(),
          "safety snapshot was taken while online", NEXT_STEP);
      }
    }
  }
}
