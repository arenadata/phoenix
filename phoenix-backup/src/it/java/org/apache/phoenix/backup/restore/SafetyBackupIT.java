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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.backup.BackupRequest;
import org.apache.phoenix.backup.backup.BackupService;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.it.BackupFixtures;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.journal.model.RestoreStepResult;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.backup.restore.planner.*;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.end2end.ParallelStatsDisabledIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

@Category(ParallelStatsDisabledTest.class)
public class SafetyBackupIT extends ParallelStatsDisabledIT {

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();
  private final List<String> snapshots = new ArrayList<>();
  private final String operation = BackupIds.newOperationId();

  @After
  public void cleanup() throws Exception {
    Admin admin = getUtility().getAdmin();
    for (String name : snapshots) {
      if (CloneService.snapshotExists(admin, name)) {
        admin.deleteSnapshot(name);
      }
    }
  }

  @Test
  public void offlineImageRecoversCurrentSchemaDataAndAllIndexes() throws Exception {
    String table = generateUniqueName();
    String other = generateUniqueName();
    String extra = generateUniqueName();
    try (PhoenixConnection connection = connect(); Statement sql = connection.createStatement();
      Admin admin = connection.getQueryServices().getAdmin()) {
      BackupFixtures.createTableWithAllIndexes(connection, table, 10);
      BackupFixtures.createTable(connection, other, 2);
      RestoreRequest request = backup(connection, StorageMode.IN_CLUSTER, table, other);
      BackupFixtures.addRows(connection, table, 11, 3);
      sql.execute("ALTER TABLE " + table + " ADD DISCOUNT INTEGER");
      sql.execute("CREATE INDEX " + extra + " ON " + table + " (NAME)");
      List<List<Object>> expected = BackupFixtures.readAll(connection, table);
      RestorePlan plan = plan(connection, request);
      Path root = request.getBackupRoot();
      RestoreContext context =
        new RestoreContext(connection, conf(), admin, request, plan, operation, "token");
      HBasePhysicalRestore restore = new HBasePhysicalRestore(context);
      SafetyBackupManager safetyBackups = new SafetyBackupManager(context);
      assertEquals(BackupErrorCode.CONFLICT,
        assertThrows(BackupException.class, safetyBackups::create).getCode());
      try (RestoreSession session =
        RestoreSession.start(connection, conf(), request, plan, operation)) {
        session.beginPhase();
        assertEquals(RestorePhase.PREPARE, session.getJournal().current().getPhase());
        session.confirmPhase();
        session.beginPhase();
        assertEquals(RestorePhase.SAFETY_BACKUP, session.getJournal().current().getPhase());
        for (String name : plan.getOfflineTables()) {
          admin.disableTable(TableName.valueOf(name));
        }
        String id = safetyBackups.create().getId();
        BackupLayout layout = new BackupLayout(root, id);
        Manifest image = ManifestIO.read(root.getFileSystem(conf()), layout.manifest());
        for (PhysicalTableEntry entry : image.getPhysicalTables()) {
          snapshots.add(entry.getSnapshot());
        }
        assertEquals(5, image.getPhysicalTables().size());
        assertEquals(6, image.getObjects().size());
        session.confirmSafetyBackup(id, "checksum");
        assertEquals(BackupErrorCode.CONFLICT,
          assertThrows(BackupException.class, safetyBackups::create).getCode());
        RestoreJournal journal = new JournalStore(conf(), root).find(operation);
        assertEquals(RestorePhase.DROP_METADATA, journal.current().getPhase());
        assertEquals("safety-" + operation, journal.getSafetyBackupId());
        for (String name : plan.getOfflineTables()) {
          assertTrue(admin.isTableDisabled(TableName.valueOf(name)));
        }
        sql.execute("ALTER TABLE " + other + " ADD OTHER_COLUMN INTEGER");
        assertEquals(2, BackupFixtures.readAll(connection, other).size());
        String target = generateUniqueName();
        CloneRequest clone = new CloneRequest();
        clone.setBackupRootDir(root.toString());
        clone.setBackupId(journal.getSafetyBackupId());
        clone.setSourceTable(table);
        clone.setTargetTable(target);
        CloneResult result = new CloneService(connection, conf()).clone(clone);
        assertTrue(result.getReport().errors().toString(), result.getReport().passed());
        assertTrue(result.getCreatedObjects().containsKey(extra));
        assertEquals(6, result.getCreatedObjects().size());
        assertEquals(expected, BackupFixtures.readAll(connection, target));
        assertTrue(sql.executeQuery("SELECT DISCOUNT FROM " + target).next());
      } finally {
        for (String name : plan.getOfflineTables()) {
          TableName physical = TableName.valueOf(name);
          if (admin.isTableDisabled(physical)) {
            admin.enableTable(physical);
          }
        }
      }
    }
  }

  @Test
  public void rejectsCatalogChangeAfterPlanningEvenWhenOffline() throws Exception {
    String table = generateUniqueName();
    TableName physical = TableName.valueOf(table);
    try (PhoenixConnection connection = connect(); Statement sql = connection.createStatement();
      Admin admin = connection.getQueryServices().getAdmin()) {
      BackupFixtures.createTable(connection, table, 2);
      RestoreRequest request = backup(connection, StorageMode.IN_CLUSTER, table);
      RestorePlan plan = plan(connection, request);
      sql.execute("ALTER TABLE " + table + " ADD DISCOUNT INTEGER");
      admin.disableTable(physical);
      try {
        assertEquals(BackupErrorCode.CONFLICT,
          assertThrows(BackupException.class,
            () -> new SafetyBackupManager(
              new RestoreContext(connection, conf(), admin, request, plan, operation, "token"))
                .create()).getCode());
        BackupLayout layout = new BackupLayout(request.getBackupRoot(), "safety-" + operation);
        assertFalse(layout.backupDir().getFileSystem(conf()).exists(layout.backupDir()));
      } finally {
        admin.enableTable(physical);
      }
    }
  }

  @Test
  public void missingTargetRecordsAbsenceWithoutTakingAnImage() throws Exception {
    String table = generateUniqueName();
    try (PhoenixConnection connection = connect(); Statement sql = connection.createStatement();
      Admin admin = connection.getQueryServices().getAdmin()) {
      BackupFixtures.createTable(connection, table, 2);
      RestoreRequest request = backup(connection, StorageMode.IN_CLUSTER, table);
      sql.execute("DROP TABLE " + table);
      removeFixtureStorage(admin, TableName.valueOf(table));
      RestorePlan plan = plan(connection, request);
      assertFalse(
        plan.getActions().stream().anyMatch(a -> a.getPhase() == RestorePhase.SAFETY_BACKUP));
      try (RestoreSession session =
        RestoreSession.start(connection, conf(), request, plan, operation)) {
        assertTrue(
          new JournalStore(conf(), request.getBackupRoot()).find(operation).isPreviouslyAbsent());
        assertThrows(BackupException.class,
          () -> new SafetyBackupManager(
            new RestoreContext(connection, conf(), admin, request, plan, operation, "token"))
              .create());
      }
    }
  }

  // This mini-cluster retains storage on SQL DROP. Simulate production's physical removal.
  private static void removeFixtureStorage(Admin admin, TableName physical) throws Exception {
    if (admin.tableExists(physical)) {
      if (admin.isTableEnabled(physical)) {
        admin.disableTable(physical);
      }
      admin.deleteTable(physical);
    }
  }

  private RestoreRequest backup(PhoenixConnection connection, StorageMode mode, String... names)
    throws Exception {
    Path root = new Path(tmp.newFolder().toURI());
    BackupRequest request = new BackupRequest();
    request.setRoot(root.toString());
    request.setTables(Arrays.asList(names));
    request.setStorage(EnumSet.of(mode));
    Manifest manifest = new BackupService(connection, conf()).backup(request).getManifest();
    for (PhysicalTableEntry e : manifest.getPhysicalTables()) {
      snapshots.add(e.getSnapshot());
    }
    return new RestoreRequest(root, manifest.getBackupId(), names[0], false, NewIndexPolicy.DROP);
  }

  private static RestorePlan plan(PhoenixConnection connection, RestoreRequest request)
    throws Exception {
    RestorePlan plan = new RestorePlanner(connection, conf()).plan(request);
    assertTrue(plan.print(), plan.getConflicts().isEmpty());
    return plan;
  }

  private static Configuration conf() {
    return getUtility().getConfiguration();
  }

  private static PhoenixConnection connect() throws Exception {
    return DriverManager.getConnection(getUrl()).unwrap(PhoenixConnection.class);
  }
}
