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

import static org.apache.phoenix.backup.restore.RestoreHook.KILL;
import static org.apache.phoenix.backup.restore.RestoreHook.before;
import static org.apache.phoenix.backup.restore.RestoreHook.runUntilKilled;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.util.ToolRunner;
import org.apache.phoenix.backup.backup.BackupRequest;
import org.apache.phoenix.backup.backup.BackupService;
import org.apache.phoenix.backup.backup.SnapshotManager;
import org.apache.phoenix.backup.catalog.CellsFile;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.cli.PhoenixBackupTool;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.it.BackupFixtures;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.journal.model.RollbackState;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.backup.restore.planner.*;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.coprocessor.generated.MetaDataProtos;
import org.apache.phoenix.end2end.ParallelStatsDisabledIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.util.QueryUtil;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

@Category(ParallelStatsDisabledTest.class)
public class RestoreRecoveryIT extends ParallelStatsDisabledIT {

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();
  private final List<String> snapshots = new ArrayList<>();
  private String operation = BackupIds.newOperationId();

  @After
  public void cleanup() throws Exception {
    Admin admin = getUtility().getAdmin();
    for (String name : snapshots) {
      if ((SnapshotManager.find(admin, name) != null)) {
        admin.deleteSnapshot(name);
      }
    }
  }

  public static class Worker {
    public static void main(String[] args) throws Exception {
      Configuration c = new Configuration();
      c.addResource(new Path(new File(args[0]).toURI()));
      // The mini-cluster test driver is registered only in the parent JVM.
      c.set(QueryServices.EXTRA_JDBC_ARGUMENTS_ATTRIB, "");
      try (PhoenixConnection conn = QueryUtil.getConnection(c).unwrap(PhoenixConnection.class)) {
        RestoreRequest request =
          new RestoreRequest(new Path(args[1]), args[2], args[3], NewIndexPolicy.DROP);
        new RestoreService(conn, c, before(SwitchStep.REGISTER, () -> {
          Files.createFile(new File(args[5]).toPath());
          Thread.sleep(120000);
        })).restore(request, new RestorePlanner(conn, c).plan(request), args[4]);
      }
    }
  }

  @Test
  public void resumesAfterWorkerProcessDiesWithStorageReplaced() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 4, 2);
      File config = tmp.newFile(), log = tmp.newFile(), ready = new File(tmp.getRoot(), "ready");
      try (OutputStream stream = Files.newOutputStream(config.toPath())) {
        conf().writeXml(stream);
      }
      Process worker = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-cp",
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
        Worker.class.getName(), config.getPath(), request.getBackupRoot().toString(),
        request.getBackupId(), t, operation, ready.getPath()).redirectErrorStream(true)
          .redirectOutput(log).start();
      JournalStore store = new JournalStore(conf(), request.getBackupRoot());
      try {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (!ready.exists() && worker.isAlive() && System.nanoTime() < deadline) {
          Thread.sleep(200);
        }
        if (!ready.exists()) {
          String message = new String(Files.readAllBytes(log.toPath()), StandardCharsets.UTF_8);
          throw new AssertionError(message.substring(Math.max(0, message.length() - 3500)));
        }
        RestoreJournal j = store.find(operation);
        trackSafety(request, j);
        assertEquals(RestorePhase.SWITCH, j.current().getPhase());
      } finally {
        worker.destroyForcibly();
        assertTrue(worker.waitFor(20, TimeUnit.SECONDS));
      }
      RestoreJournal interrupted = store.find(operation);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      int exit = ToolRunner.run(new Configuration(conf()),
        new PhoenixBackupTool(new PrintStream(out), System.err), new String[] { "resume", "--root",
          request.getBackupRoot().toString(), "--operation", operation, "--json" });
      assertEquals(out.toString("UTF-8"), 0, exit);
      JsonNode response = new ObjectMapper().readTree(out.toByteArray());
      assertEquals(operation, response.path("operationId").asText());
      assertEquals("COMPLETE", response.path("state").asText());
      RestoreJournal done = store.find(operation);
      assertEquals(interrupted.getSafetyBackupId(), done.getSafetyBackupId());
      assertEquals(interrupted.lastCompleted().getCompletedAt(), done.getSteps()
        .get(interrupted.getSteps().indexOf(interrupted.lastCompleted())).getCompletedAt());
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
      assertEquals(BackupErrorCode.CONFLICT,
        assertThrows(BackupException.class,
          () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation))
            .getCode());
    }
  }

  @Test
  public void resumesWithIndexesAndCanStillRollBack() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 4, 2);
      interrupt(conn, request, SwitchStep.OPEN);
      JournalStore store = new JournalStore(conf(), request.getBackupRoot());
      trackSafety(request, store.find(operation));
      BackupException error = assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf(), before(RestorePhase.VERIFY, () -> {
          throw new IllegalStateException("injected");
        })).resume(request.getBackupRoot(), operation));
      RestoreJournal result = store.find(operation);
      assertEquals(error.getMessage(), RollbackState.SUCCEEDED, result.getRollback());
      assertEquals(5, BackupFixtures.readAll(conn, t).size());
      assertEquals(1, result.getRollbackVerification().getIndexes().size());
    }
  }

  @Test
  public void resumesAndUndoesRestoreKilledInsideRebuild() throws Exception {
    for (boolean undo : new boolean[] { false, true }) {
      String t = generateUniqueName(), index = generateUniqueName();
      operation = BackupIds.newOperationId();
      try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
        BackupFixtures.createTable(conn, t, 5);
        sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
        RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
        BackupFixtures.addRows(conn, t, 6, 2);
        interrupt(conn, request, RestorePhase.VERIFY);
        JournalStore store = new JournalStore(conf(), request.getBackupRoot());
        trackSafety(request, store.find(operation));
        // The worker died after it had emptied the index, which gave it new regions
        try (RestoreSession worker = RestoreSession.resume(store, operation)) {
          worker.markIndexRebuilt(index);
        }
        Admin admin = getUtility().getAdmin();
        admin.disableTable(TableName.valueOf(index));
        admin.truncateTable(TableName.valueOf(index), false);
        RestoreJournal result =
          new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, undo);
        assertEquals(undo ? RestoreState.FAILED : RestoreState.COMPLETE, result.getState());
        assertEquals(undo ? 7 : 5, BackupFixtures.readAll(conn, t).size());
        assertFalse(admin.getDescriptor(TableName.valueOf(index)).isReadOnly());
        assertEquals(undo ? 7 : 5, getUtility().countRows(TableName.valueOf(index)));
      }
    }
  }

  @Test
  public void startsAndResumesPendingPlanWithDifferentStepWording() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      ObjectMapper mapper = new ObjectMapper();
      ObjectNode saved = mapper.valueToTree(plan(conn, request));
      ((ObjectNode) saved.withArray("actions").get(0)).put("description", "Earlier wording");
      RestorePlan plan = mapper.treeToValue(saved, RestorePlan.class);
      try (RestoreSession ignored = RestoreSession.start(conn, conf(), request, plan, operation)) {
        // Simulate a worker stopping before it starts the first step.
      }
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      trackSafety(request, result);
      assertEquals(RestoreState.COMPLETE, result.getState());
      assertEquals(3, result.getVerification().getPhoenixRowCount());
    }
  }

  @Test
  public void resumesBeforeDropAndKeepsOriginalSafetyImage() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, SwitchStep.REMOVE_DEFINITION);
      RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, j);
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      assertEquals(j.getSafetyBackupId(), result.getSafetyBackupId());
      assertEquals(RestoreState.COMPLETE, result.getState());
    }
  }

  @Test
  public void confirmsDisableThatCompletedBeforeWorkerDied() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.SAFETY_BACKUP);
      getUtility().getAdmin().disableTable(TableName.valueOf(t));
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      trackSafety(request, result);
      assertEquals(RestoreState.COMPLETE, result.getState());
      assertEquals(2, result.getVerification().getPhoenixRowCount());
    }
  }

  @Test
  public void refusesCatalogDriftBeforeTakingTableOffline() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.SAFETY_BACKUP);
      sql.execute("ALTER TABLE " + t + " ADD NEW_COLUMN INTEGER");
      assertResumeStops(conn, request, "definition changed since planning");
      assertTrue(getUtility().getAdmin().isTableEnabled(TableName.valueOf(t)));
      assertTrue(sql.executeQuery("SELECT NEW_COLUMN FROM " + t).next());
    }
  }

  @Test
  public void resumeStopsIfPlanChangedBeforeRestoreBegan() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.PREPARE);
      sql.execute("ALTER TABLE " + t + " ADD NEW_COLUMN INTEGER");
      assertResumeStops(conn, request, "initial plan changed");
      assertTrue(getUtility().getAdmin().isTableEnabled(TableName.valueOf(t)));
    }
  }

  @Test
  public void resumeStopsIfSafetyBackupChanged() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, SwitchStep.REGISTER);
      RestoreJournal journal = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, journal);
      org.apache.hadoop.fs.FileSystem fs = request.getBackupRoot().getFileSystem(conf());
      org.apache.hadoop.fs.Path file =
        new BackupLayout(request.getBackupRoot(), journal.getSafetyBackupId()).manifest();
      Manifest original = ManifestIO.read(fs, file);
      Manifest changed = ManifestIO.read(fs, file);
      changed.setCreatedBy("someone else");
      fs.delete(file, false);
      ManifestIO.write(fs, file, changed);
      assertResumeStops(conn, request, "safety backup changed");

      fs.delete(file, false);
      ManifestIO.write(fs, file, original);
      assertEquals(RestoreState.COMPLETE,
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation).getState());
    }
  }

  @Test
  public void lateDropIsRefusedAfterAutomaticRollback() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 3, 2);
      long original = conn.getTableNoCache(t).getTimeStamp();
      RestorePlan plan = plan(conn, request);
      RestoreService service = new RestoreService(conn, conf(), new RestoreListener() {
        @Override
        public void beforeSwitch(SwitchStep step, String object) {
          if (step == SwitchStep.REMOVE_DEFINITION) {
            RestoreRecoveryIT.<RuntimeException> throwAny(new IOException("no answer"));
          }
        }
      });
      assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      RestoreJournal journal = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, journal);
      assertTrue("the final state is known", journal.isReverted());
      assertEquals(RollbackState.SUCCEEDED, journal.getRollback());
      assertLateDropIsRefused(conn, t, original);
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void undoPutsBackTableThatPhoenixRemovedLate() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 3, 2);
      interrupt(conn, request, SwitchStep.REMOVE_DEFINITION);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      PTable table = conn.getTableNoCache(t);
      new PhoenixMetadataRemover(conn).remove(TableLookup.refOf(table), table.getTimeStamp());
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertEquals(RestoreState.FAILED, result.getState());
      assertEquals(RollbackState.SUCCEEDED, result.getRollback());
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void repeatsSwitchAfterLostAnswer() throws Exception {
    // The process died just after it had asked HBase or Phoenix, and never saw the answer
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 4, 2);
      RestorePlan plan = plan(conn, request);
      interrupt(conn, request, SwitchStep.RESTORE_DATA);
      JournalStore store = new JournalStore(conf(), request.getBackupRoot());
      RestoreJournal journal = store.find(operation);
      trackSafety(request, journal);
      getUtility().getAdmin().restoreSnapshot(plan.getSnapshots().get(t), false);

      org.apache.hadoop.fs.FileSystem fs = request.getBackupRoot().getFileSystem(conf());
      Manifest image = ManifestIO.read(fs, request.getLayout().manifest());
      SavedSystemCatalogRows rows = RestorePlanner.prepareCatalog(image.getObjects(),
        CellsFile.readChecked(fs, request.getLayout(), image, "check"), false);
      for (BackupObject object : image.getObjects()) {
        String name = object.ref().getFullName();
        RestoreHook kill = before(SwitchStep.REGISTER, name, KILL);
        runUntilKilled(
          () -> new RestoreService(conn, conf(), kill).resume(request.getBackupRoot(), operation));
        new PhoenixTableRegistrar(conn, plan, journal.getToken(), Collections.emptyMap())
          .register(object, rows);
      }
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      assertEquals(RestoreState.COMPLETE, result.getState());
      assertEquals(1, result.getVerification().getIndexes().size());
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void resumesAfterKillAtEachSwitchStep() throws Exception {
    killAtEachSwitchStep(false);
  }

  @Test
  public void undoesAfterKillAtEachSwitchStep() throws Exception {
    killAtEachSwitchStep(true);
  }

  @Test
  public void takesSafetyBackupAgainIfItWasNotRecorded() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestorePlan plan = plan(conn, request);
      JournalStore store = new JournalStore(conf(), request.getBackupRoot());
      File dir =
        new File(store.path(request.getBackupId(), operation).getParent().toUri().getPath());
      RestoreService service =
        new RestoreService(conn, conf(), before(RestorePhase.SAFETY_BACKUP, () -> {
          assertTrue(dir.setWritable(false));
        }));
      try {
        assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      } finally {
        assertTrue(dir.setWritable(true));
      }
      RestoreJournal journal = store.find(operation);
      assertEquals(RestorePhase.SAFETY_BACKUP, journal.current().getPhase());
      assertNull(journal.getSafetyBackupId());
      // Somebody needed the table and didn't know about the restore
      getUtility().getAdmin().enableTable(TableName.valueOf(t));
      BackupFixtures.addRows(conn, t, 4, 2);

      runUntilKilled(() -> new RestoreService(conn, conf(), before(RestorePhase.VERIFY, KILL))
          .resume(request.getBackupRoot(), operation));
      trackSafety(request, store.find(operation));
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
      new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertEquals(5, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void undoesInterruptedRestoreOnRequest() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 3, 2);
      interrupt(conn, request, SwitchStep.RESTORE_DATA);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertEquals(RestoreState.FAILED, result.getState());
      assertEquals(RollbackState.SUCCEEDED, result.getRollback());
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
      BackupFixtures.addRows(conn, t, 5, 1);
      assertEquals(5, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void undoesRestoreWhoseTableWasAlteredBeforeSwitch() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); PhoenixConnection other = connect();
      Statement ddl = other.createStatement()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 3, 2);
      interrupt(conn, request, SwitchStep.REMOVE_DEFINITION);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      ddl.execute("ALTER TABLE " + t + " ADD CLIENT_COLUMN VARCHAR");

      BackupException refused = assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation));
      assertTrue(refused.getMessage(), refused.getMessage().contains("not been replaced yet"));
      assertFalse(refused.getMessage(), refused.getMessage().contains("drop it"));
      new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertTrue(getUtility().getAdmin().isTableEnabled(TableName.valueOf(t)));
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
      assertEquals("CLIENT_COLUMN",
        conn.getTableNoCache(t).getColumnForColumnName("CLIENT_COLUMN").getName().getString());
    }
  }

  @Test
  public void undoSaysHowToReopenTableWithOtherRegions() throws Exception {
    String t = generateUniqueName();
    TableName table = TableName.valueOf(t);
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.SAFETY_BACKUP);
      split(t, PInteger.INSTANCE.toBytes(2));
      Admin admin = getUtility().getAdmin();
      // As if the restore was killed right after it took the table offline
      admin.disableTable(table);

      BackupException refused = assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true));
      assertTrue(refused.getMessage(),
        refused.getMessage().contains("Check its data, then enable it in the HBase shell"));
      assertTrue(admin.isTableDisabled(table));
      admin.enableTable(table);
      new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void undoDoesNotReopenForeignTableWithSameName() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); PhoenixConnection other = connect();
      Statement ddl = other.createStatement()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, SwitchStep.RESTORE_DATA);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      try {
        ddl.execute("CREATE TABLE " + t + " (OTHER INTEGER PRIMARY KEY)");
      } catch (SQLException e) {
        // Phoenix registers the table, then finds its HBase table offline
      }
      assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true));
      assertTrue(getUtility().getAdmin().isTableDisabled(TableName.valueOf(t)));
    }
  }

  @Test
  public void undoRemovesCloneOfImportedSnapshot() throws Exception {
    String t = generateUniqueName();
    TableName table = TableName.valueOf(t);
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.EXPORT, t);
      sql.execute("DROP TABLE " + t);
      Admin admin = getUtility().getAdmin();
      if (admin.tableExists(table)) {
        // This mini-cluster keeps the HBase table on DROP
        admin.disableTable(table);
        admin.deleteTable(table);
      }
      interrupt(conn, request, SwitchStep.RESTORE_DATA);
      String imported =
        importedSnapshot(new JournalStore(conf(), request.getBackupRoot()).find(operation));
      admin.cloneSnapshot(imported, table);
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertEquals(RollbackState.SUCCEEDED, result.getRollback());
      assertFalse(admin.tableExists(table));
      assertFalse((SnapshotManager.find(admin, imported) != null));
    }
  }

  @Test
  public void finishesReleaseWhoseTablesWereSplitMeanwhile() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 6);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.RELEASE);
      RestoreJournal journal = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, journal);
      RestoreTableLock tableLock =
        new RestoreTableLock(getUtility().getAdmin(), journal.getToken());

      // Killed after it released the index
      tableLock.unlockTable(TableName.valueOf(index));
      split(index, Bytes.toBytes("m"));
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      assertEquals(RestoreState.COMPLETE, result.getState());
      BackupFixtures.addRows(conn, t, 7, 1);
      assertEquals(7, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void finishesReleaseThatWasNotRecorded() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 6);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.RELEASE);
      RestoreJournal journal = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, journal);
      new RestoreTableLock(getUtility().getAdmin(), journal.getToken())
        .unlockTable(TableName.valueOf(t));
      split(t, PInteger.INSTANCE.toBytes(3));
      BackupFixtures.addRows(conn, t, 7, 1);
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      assertEquals(RestoreState.COMPLETE, result.getState());
      assertEquals(7, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void repeatsUnfinishedSafetyBackup() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.SAFETY_BACKUP);
      String token =
        new JournalStore(conf(), request.getBackupRoot()).find(operation).getToken();
      String safetyId = BackupIds.safetyBackupId(BackupIds.uniqueOperationId(operation, token));
      BackupLayout layout = new BackupLayout(request.getBackupRoot(), safetyId);
      layout.metadataDir().getFileSystem(conf()).mkdirs(layout.metadataDir());
      Admin admin = getUtility().getAdmin();
      String unfinished = BackupIds.SNAPSHOT_PREFIX + safetyId + "_unfinished";
      admin.snapshot(unfinished, TableName.valueOf(t));
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      trackSafety(request, result);
      assertEquals(RestoreState.COMPLETE, result.getState());
      assertFalse((SnapshotManager.find(admin, unfinished) != null));
    }
  }

  @Test
  public void repeatsUnfinishedImport() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.EXPORT, t);
      interrupt(conn, request, RestorePhase.PREPARE);
      RestoreJournal journal = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      Path hbaseRoot = CommonFSUtils.getRootDir(conf());
      Path unfinished = SnapshotDescriptionUtils.getWorkingSnapshotDir(importedSnapshot(journal),
        hbaseRoot, conf());
      hbaseRoot.getFileSystem(conf()).mkdirs(unfinished);
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      trackSafety(request, result);
      assertEquals(RestoreState.COMPLETE, result.getState());
    }
  }

  @Test
  public void dryRunReportsUnfinishedRestore() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.VERIFY);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      String conflicts = new RestorePlanner(conn, conf()).plan(request).getConflicts().toString();
      assertTrue(conflicts,
        conflicts.contains("Another restore or clone of " + t + " isn't finished"));
      new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      plan(conn, request);
    }
  }

  @Test
  public void finishesReleaseAfterTableWasAltered() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 6);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interruptRelease(conn, request);
      sql.execute("ALTER TABLE " + t + " ADD EXTRA VARCHAR");
      drop(sql, "DROP INDEX " + index + " ON " + t, index);
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      assertEquals(RestoreState.COMPLETE, result.getState());
      sql.execute("UPSERT INTO " + t + " (ID, EXTRA) VALUES (7, 'x')");
      conn.commit();
      assertEquals(7, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void finishesReleaseAfterTableWasDropped() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interruptRelease(conn, request);
      drop(sql, "DROP TABLE " + t, t);
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      assertEquals(RestoreState.COMPLETE, result.getState());
      assertFalse(getUtility().getAdmin().tableExists(TableName.valueOf(t)));
    }
  }

  @Test
  public void resumesAfterJournalCouldNotBeSaved() throws Exception {
    resumesWithoutSavedProgress(false);
  }

  @Test
  public void resumesAfterFailureCouldNotBeSaved() throws Exception {
    resumesWithoutSavedProgress(true);
  }

  /** Clusters can share a backup directory, and the other one can have a table with this name */
  @Test
  public void refusesToResumeOnAnotherCluster() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, SwitchStep.REMOVE_DEFINITION);
      RestoreJournal journal = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, journal);
      String cluster = journal.getPlan().getClusterId();
      setClusterOfJournal(request, "other-cluster");
      RestoreService service = new RestoreService(conn, conf());
      for (boolean undo : new boolean[] { false, true }) {
        BackupException refused = assertThrows(BackupException.class,
          () -> service.resume(request.getBackupRoot(), operation, undo));
        assertEquals(BackupErrorCode.CONFLICT, refused.getCode());
        assertTrue(refused.getMessage(), refused.getMessage().contains("other-cluster"));
        assertTrue(getUtility().getAdmin().isTableDisabled(TableName.valueOf(t)));
      }

      setClusterOfJournal(request, cluster);
      assertEquals(RestoreState.COMPLETE,
        service.resume(request.getBackupRoot(), operation).getState());
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void resumeReportsRestoreThatItRolledBack() throws Exception {
    checkResumeOfFailedRestore(null, BackupErrorCode.INTERNAL);
  }

  @Test
  public void resumeReturnsCodeOfOriginalFailure() throws Exception {
    checkResumeOfFailedRestore(BackupErrorCode.VERIFICATION_FAILED,
      BackupErrorCode.VERIFICATION_FAILED);
  }

  @Test
  public void statusShowsWarningsOfFinishedRestore() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("ALTER TABLE " + t + " SET UPDATE_CACHE_FREQUENCY=900000");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      trackSafety(request,
        new RestoreService(conn, conf()).restore(request, plan(conn, request), operation));
      String status = run(0, "status", request);
      assertTrue(status, status.contains("Warning: clients can use the old definition of " + t));
    }
  }

  @Test
  public void undoBeforeSwitchOnlyReopensTable() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.SWITCH);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      assertTrue(getUtility().getAdmin().isTableDisabled(TableName.valueOf(t)));
      long version = conn.getTableNoCache(t).getTimeStamp();
      new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertEquals(version, conn.getTableNoCache(t).getTimeStamp());
      BackupFixtures.addRows(conn, t, 3, 1);
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void refusesIdenticalRegistrationFromAnotherOperation() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestorePlan plan = plan(conn, request);
      interrupt(conn, request, SwitchStep.REGISTER);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      org.apache.hadoop.fs.FileSystem fs = request.getBackupRoot().getFileSystem(conf());
      Manifest image = ManifestIO.read(fs, request.getLayout().manifest());
      SavedSystemCatalogRows rows = RestorePlanner.prepareCatalog(image.getObjects(),
        CellsFile.readChecked(fs, request.getLayout(), image, "check"), false);
      new PhoenixTableRegistrar(conn, plan, "different-operation", Collections.emptyMap())
        .register(image.getObjects().get(0), rows);
      BackupException failure = assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation));
      assertEquals(BackupErrorCode.CONFLICT, failure.getCode());
      assertTrue(failure.getMessage(), failure.getMessage().contains("created by someone else"));
      assertTrue(getUtility().getAdmin().isTableDisabled(TableName.valueOf(t)));
    }
  }

  @Test
  public void retryCleanupWithoutReplayingVerifiedRestore() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupException failure = assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf(), before(RestorePhase.RELEASE, () -> {
          throw new IllegalStateException("cleanup unavailable");
        })).restore(request, plan(conn, request), operation));
      assertEquals(BackupErrorCode.PARTIAL, failure.getCode());
      RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, j);
      assertEquals(RestoreState.RUNNING, j.getState());
      assertEquals(RestorePhase.RELEASE, j.current().getPhase());
      String status = run(0, "status", request);
      assertTrue(status, status.contains(j.resumeCommand() + " to finish the release"));
      assertFalse("resume refuses it now", status.contains("--rollback"));
      BackupException refused = assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true));
      assertEquals(refused.getMessage(), BackupErrorCode.CONFLICT, refused.getCode());
      assertTrue(refused.getMessage(), refused.getMessage().contains("already verified"));
      RestoreJournal complete = new RestoreService(conn, conf(), new RestoreListener() {
        @Override
        public void beforePhase(RestorePhase phase) {
          assertEquals(RestorePhase.RELEASE, phase);
        }
      }).resume(request.getBackupRoot(), operation);
      assertEquals(RestoreState.COMPLETE, complete.getState());
      assertEquals("the restore must not be verified again", j.lastCompleted().getCompletedAt(),
        complete.getSteps().get(j.getSteps().indexOf(j.lastCompleted())).getCompletedAt());
      BackupFixtures.addRows(conn, t, 4, 1);
      RestorePlan next = plan(conn, request);
      try (RestoreSession session =
        RestoreSession.start(conn, conf(), request, next, BackupIds.newOperationId())) {
        session.beginPhase();
        session.fail(failure, true);
      }
    }
  }

  @Test
  public void refusesReplacedOfflineStorage() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, SwitchStep.RESTORE_DATA);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      TableName table = TableName.valueOf(t);
      Admin admin = getUtility().getAdmin();
      org.apache.hadoop.hbase.client.TableDescriptor descriptor = admin.getDescriptor(table);
      admin.deleteTable(table);
      admin.createTable(descriptor);
      admin.disableTable(table);
      BackupException failure = assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation));
      assertEquals(BackupErrorCode.CONFLICT, failure.getCode());
      assertTrue(admin.isTableDisabled(table));
    }
  }

  @Test
  public void rejectsWriterDuringVerificationAndDetectsSnapshotDrift() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestoreJournal result = new RestoreService(conn, conf(), before(RestorePhase.VERIFY, () -> {
        try (PhoenixConnection writer = connect()) {
          assertThrows(java.sql.SQLException.class, () -> BackupFixtures.addRows(writer, t, 4, 1));
        }
      })).restore(request, plan(conn, request), operation);
      trackSafety(request, result);
      BackupFixtures.addRows(conn, t, 4, 1);
      SnapshotComparator comparator = new SnapshotComparator(getUtility().getAdmin(), conf());
      BackupException failure =
        assertThrows(BackupException.class, () -> comparator.compare(t, snapshots.get(0)));
      assertEquals(BackupErrorCode.VERIFICATION_FAILED, failure.getCode());
      // An extra and a missing row cancel out in an aggregate count.
      try (Statement sql = conn.createStatement()) {
        sql.execute("DELETE FROM " + t + " WHERE ID = 1");
        conn.commit();
      }
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
      BackupException mismatch =
        assertThrows(BackupException.class, () -> comparator.compare(t, snapshots.get(0)));
      assertEquals(BackupErrorCode.VERIFICATION_FAILED, mismatch.getCode());
    }
  }

  @Test
  public void refusesForeignTableInPlaceOfRebuiltIndex() throws Exception {
    // The restore had recorded a rebuild of the index before somebody replaced its HBase table
    String t = generateUniqueName(), index = generateUniqueName();
    TableName indexTable = TableName.valueOf(index);
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.VERIFY);
      JournalStore store = new JournalStore(conf(), request.getBackupRoot());
      trackSafety(request, store.find(operation));
      try (RestoreSession worker = RestoreSession.resume(store, operation)) {
        worker.markIndexRebuilt(index);
      }
      Admin admin = getUtility().getAdmin();
      admin.disableTable(indexTable);
      admin.deleteTable(indexTable);
      admin.createTable(TableDescriptorBuilder.newBuilder(indexTable)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.of("FOREIGN")).build());
      for (boolean undo : new boolean[] { false, true }) {
        BackupException refused = assertThrows(BackupException.class,
          () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, undo));
        assertTrue(refused.getMessage(), refused.getMessage().contains("by someone else"));
        assertTrue(admin.isTableEnabled(indexTable));
        assertTrue(admin.getDescriptor(indexTable).hasColumnFamily(Bytes.toBytes("FOREIGN")));
      }
    }
  }

  @Test
  public void undoesRestoreWhoseBackupIsDamaged() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 3, 2);
      interrupt(conn, request, SwitchStep.RESTORE_DATA);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      deleteSavedCatalog(request);

      BackupException refused = assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation));
      assertEquals(refused.getMessage(), BackupErrorCode.BACKUP_CORRUPT, refused.getCode());
      assertTrue(refused.getNextStep(), refused.getNextStep().contains("--rollback"));
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertEquals(RollbackState.SUCCEEDED, result.getRollback());
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void finishesReleaseWhoseBackupIsDamaged() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interruptRelease(conn, request);
      deleteSavedCatalog(request);
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      assertEquals(RestoreState.COMPLETE, result.getState());
      BackupFixtures.addRows(conn, t, 3, 1);
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void keepsSafetyBackupOfRestoreWithSameId() throws Exception {
    // Two backup directories don't know about each other, but their snapshots are in one cluster
    String t = generateUniqueName(), other = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      BackupFixtures.createTable(conn, other, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestoreRequest otherRequest = backup(conn, StorageMode.IN_CLUSTER, other);
      BackupFixtures.addRows(conn, t, 3, 2);
      interrupt(conn, request, SwitchStep.RESTORE_DATA);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));

      trackSafety(otherRequest,
        new RestoreService(conn, conf()).restore(otherRequest, plan(conn, otherRequest),
          operation));
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertEquals(RollbackState.SUCCEEDED, result.getRollback());
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void keepsSnapshotOfAnotherTableWithNameOfImport() throws Exception {
    String t = generateUniqueName(), other = generateUniqueName();
    Admin admin = getUtility().getAdmin();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      BackupFixtures.createTable(conn, other, 2);
      RestoreRequest request = backup(conn, StorageMode.EXPORT, t);
      RestorePlan plan = plan(conn, request);
      String foreign = BackupIds.importedSnapshotName(plan.getSnapshots().get(t), operation);
      admin.snapshot(foreign, TableName.valueOf(other));
      snapshots.add(foreign);
      trackSafety(request, new RestoreService(conn, conf()).restore(request, plan, operation));
      assertEquals(TableName.valueOf(other), SnapshotManager.find(admin, foreign).getTableName());
    }
  }

  @Test
  public void versionNeverGoesBackAfterRepeatedKills() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      Path root = request.getBackupRoot();
      interrupt(conn, request, RestorePhase.VERIFY);
      trackSafety(request, new JournalStore(conf(), root).find(operation));
      resumeUntil(conn, root, before(RestorePhase.VERIFY, KILL));
      long version = TableLookup.requireNoCache(conn, t).getSequenceNumber();
      // Now the version is known only to the process that removes the definition
      resumeUntil(conn, root, before(SwitchStep.RESTORE_DATA, KILL));
      resumeUntil(conn, root, before(RestorePhase.VERIFY, KILL));
      long next = TableLookup.requireNoCache(conn, t).getSequenceNumber();
      assertTrue(next + " after " + version, next > version);

      resumeUntil(conn, root, before(SwitchStep.RESTORE_DATA, KILL));
      new RestoreService(conn, conf()).resume(root, operation, true);
      long last = TableLookup.requireNoCache(conn, t).getSequenceNumber();
      assertTrue(last + " after " + next, last > next);
    }
  }

  @Test
  public void keepsColumnThatSomeoneAddedToRestoredTable() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); PhoenixConnection other = connect();
      Statement ddl = other.createStatement()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 3, 2);
      interrupt(conn, request, RestorePhase.VERIFY);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      ddl.execute("ALTER TABLE " + t + " ADD LATE_COL VARCHAR");
      for (boolean undo : new boolean[] { false, true }) {
        BackupException refused = assertThrows(BackupException.class,
          () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, undo));
        assertTrue(refused.getMessage(), refused.getMessage().contains("by someone else"));
        assertEquals("LATE_COL",
          conn.getTableNoCache(t).getColumnForColumnName("LATE_COL").getName().getString());
      }
      // As the message advises
      PTable altered = conn.getTableNoCache(t);
      new PhoenixMetadataRemover(conn).remove(TableLookup.refOf(altered), altered.getTimeStamp());
      new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void dryRunReportsRestoreKilledBeforeItOpenedTable() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, before(SwitchStep.REGISTER, index, KILL));
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      for (SwitchStep step : new SwitchStep[] { SwitchStep.REGISTER, SwitchStep.OPEN }) {
        String conflicts = new RestorePlanner(conn, conf()).plan(request).getConflicts().toString();
        assertTrue(step + conflicts,
          conflicts.contains("Another restore or clone of " + t + " isn't finished"));
        resumeUntil(conn, request.getBackupRoot(), before(SwitchStep.OPEN, KILL));
      }
      new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      plan(conn, request);
    }
  }

  @Test
  public void lateDropCannotRemoveTableThatWasPutBack() throws Exception {
    // Phoenix can get the request to remove the definition after the process that sent it died
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 3, 2);
      long original = conn.getTableNoCache(t).getTimeStamp();
      interrupt(conn, request, SwitchStep.REMOVE_DEFINITION);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertTrue(result.isReverted());
      assertLateDropIsRefused(conn, t, original);
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void undoWaitsForEarlierRequestToDisableTable() throws Exception {
    // HBase still turns the table off when the rollback starts
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      Admin admin = getUtility().getAdmin();
      interrupt(conn, request, before(RestorePhase.SAFETY_BACKUP, () -> {
        admin.disableTableAsync(TableName.valueOf(t));
        KILL.run();
      }));
      new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, true);
      assertTrue(admin.isTableEnabled(TableName.valueOf(t)));
      BackupFixtures.addRows(conn, t, 3, 1);
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void jsonOfRollbackHasItsWarnings() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + generateUniqueName() + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.VERIFY);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      // Indexes can't be checked without it
      Configuration noMapReduce = new Configuration(conf());
      noMapReduce.set("mapreduce.framework.name", "none");
      JsonNode json = new ObjectMapper()
        .readTree(run(noMapReduce, 0, "resume", request, "--rollback", "--json"));
      assertEquals("SUCCEEDED", json.path("rollback").asText());
      assertTrue(json.path("reverted").asBoolean());
      String warnings = json.at("/rollbackVerification/warnings").toString();
      assertTrue(warnings, warnings.contains("its rows and indexes weren't checked"));
    }
  }

  @Test
  public void backupDryRunRefusesTableThatIsBeingRestored() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, RestorePhase.VERIFY);
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      BackupRequest dryRun = new BackupRequest();
      dryRun.setRoot(request.getBackupRoot().toString());
      dryRun.setTables(Collections.singletonList(t));
      dryRun.setStorage(EnumSet.of(StorageMode.IN_CLUSTER));
      dryRun.setDryRun(true);
      BackupException refused =
        assertThrows(BackupException.class, () -> new BackupService(conn, conf()).backup(dryRun));
      assertTrue(refused.getMessage(), refused.getMessage().contains("is being restored"));
      new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      new BackupService(conn, conf()).backup(dryRun);
    }
  }

  private void trackSafety(RestoreRequest request, RestoreJournal journal) throws Exception {
    if (journal.getSafetyBackupId() != null) {
      BackupLayout layout = new BackupLayout(request.getBackupRoot(), journal.getSafetyBackupId());
      Manifest image =
        ManifestIO.read(request.getBackupRoot().getFileSystem(conf()), layout.manifest());
      for (PhysicalTableEntry entry : image.getPhysicalTables()) {
        snapshots.add(entry.getSnapshot());
      }
    }
  }

  private void interrupt(PhoenixConnection conn, RestoreRequest request, RestorePhase phase)
    throws Exception {
    interrupt(conn, request, before(phase, KILL));
  }

  private void interrupt(PhoenixConnection conn, RestoreRequest request, SwitchStep step)
    throws Exception {
    interrupt(conn, request, before(step, KILL));
  }

  private void interrupt(PhoenixConnection conn, RestoreRequest request, RestoreHook hook)
    throws Exception {
    RestorePlan plan = plan(conn, request);
    runUntilKilled(() -> new RestoreService(conn, conf(), hook).restore(request, plan, operation));
  }

  /** The restore stays as it was, so it can go on after the cause is fixed */
  private void assertResumeStops(PhoenixConnection conn, RestoreRequest request, String reason)
    throws Exception {
    JournalStore store = new JournalStore(conf(), request.getBackupRoot());
    RestorePhase phase = store.find(operation).current().getPhase();
    BackupException e = assertThrows(BackupException.class,
      () -> new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation));
    assertEquals(e.getMessage(), BackupErrorCode.CONFLICT, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains(reason));
    assertEquals(RestoreState.RUNNING, store.find(operation).getState());
    assertEquals(phase, store.find(operation).current().getPhase());
  }

  @SuppressWarnings("unchecked")
  private static <E extends Throwable> void throwAny(Throwable e) throws E {
    throw (E) e;
  }

  private void killAtEachSwitchStep(boolean undo) throws Exception {
    String t = generateUniqueName(), dropped = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + dropped + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      List<List<Object>> saved = BackupFixtures.readAll(conn, t);
      for (SwitchStep step : SwitchStep.values()) {
        // With these changes the switch needs every kind of operation
        if (
          conn.getTableNoCache(t).getIndexes().stream()
            .anyMatch(index -> index.getName().getString().equals(dropped))
        ) {
          sql.execute("DROP INDEX " + dropped + " ON " + t);
          Admin admin = getUtility().getAdmin();
          admin.disableTable(TableName.valueOf(dropped));
          admin.deleteTable(TableName.valueOf(dropped));
        }
        if (conn.getTableNoCache(t).getIndexes().isEmpty()) {
          sql.execute("CREATE INDEX " + generateUniqueName() + " ON " + t + " (AMOUNT)");
        }
        BackupFixtures.addRows(conn, t, 4, 2);
        List<List<Object>> original = BackupFixtures.readAll(conn, t);
        operation = BackupIds.newOperationId();
        interrupt(conn, request, step);
        trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
        RestoreJournal result =
          new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation, undo);
        assertEquals(step.name(), undo ? RestoreState.FAILED : RestoreState.COMPLETE,
          result.getState());
        assertEquals(step.name(), undo ? original : saved, BackupFixtures.readAll(conn, t));
        assertEquals(step.name(), !undo,
          getUtility().getAdmin().tableExists(TableName.valueOf(dropped)));
      }
    }
  }

  private static String importedSnapshot(RestoreJournal journal) {
    RestorePlan plan = journal.getPlan();
    assertEquals(1, plan.getImports().size());
    String snapshot = plan.getSnapshots().get(plan.getTable());
    return BackupIds.importedSnapshotName(snapshot,
      BackupIds.uniqueOperationId(journal.getOperationId(), journal.getToken()));
  }

  private void interruptRelease(PhoenixConnection conn, RestoreRequest request) throws Exception {
    interrupt(conn, request, RestorePhase.RELEASE);
    trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
  }

  /**
   * Drops the way a real cluster does. This mini-cluster deletes the rows instead of the HBase
   * table, which a read-only table refuses after the definition is gone.
   */
  private static void drop(Statement sql, String ddl, String storage) throws Exception {
    assertThrows(SQLException.class, () -> sql.execute(ddl));
    Admin admin = getUtility().getAdmin();
    admin.disableTable(TableName.valueOf(storage));
    admin.deleteTable(TableName.valueOf(storage));
  }

  private void resumesWithoutSavedProgress(boolean stepFails) throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestorePlan plan = plan(conn, request);
      JournalStore store = new JournalStore(conf(), request.getBackupRoot());
      File dir =
        new File(store.path(request.getBackupId(), operation).getParent().toUri().getPath());
      RestoreService service =
        new RestoreService(conn, conf(), before(SwitchStep.RESTORE_DATA, () -> {
          assertTrue(dir.setWritable(false));
          if (stepFails) {
            throw new IllegalStateException("injected");
          }
        }));
      BackupException failure;
      try {
        failure =
          assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      } finally {
        assertTrue(dir.setWritable(true));
      }
      assertEquals(BackupErrorCode.PARTIAL, failure.getCode());
      assertTrue(failure.getNextStep(), failure.getNextStep()
        .contains("resume --root " + request.getBackupRoot() + " --operation " + operation));
      RestoreJournal result =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      trackSafety(request, result);
      assertEquals(RestoreState.COMPLETE, result.getState());
    }
  }

  private void setClusterOfJournal(RestoreRequest request, String clusterId) throws Exception {
    JournalStore store = new JournalStore(conf(), request.getBackupRoot());
    File file = new File(store.path(request.getBackupId(), operation).toUri().getPath());
    ObjectMapper mapper = new ObjectMapper();
    ObjectNode journal = (ObjectNode) mapper.readTree(file);
    ((ObjectNode) journal.get("plan")).put("clusterId", clusterId);
    mapper.writeValue(file, journal);
  }

  private static void split(String table, byte[] key) throws Exception {
    Admin admin = getUtility().getAdmin();
    byte[] region = admin.getRegions(TableName.valueOf(table)).get(0).getRegionName();
    admin.splitRegionAsync(region, key).get(60, TimeUnit.SECONDS);
  }

  private void checkResumeOfFailedRestore(BackupErrorCode failure, BackupErrorCode reported)
    throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      interrupt(conn, request, SwitchStep.REMOVE_DEFINITION);
      JournalStore store = new JournalStore(conf(), request.getBackupRoot());
      trackSafety(request, store.find(operation));
      try (RestoreSession session = RestoreSession.resume(store, operation)) {
        session.fail(new BackupException(BackupErrorCode.PARTIAL, t, "rollback failed", "resume"),
          false, failure);
      }
      int exitCode = reported.exitCode();
      JsonNode result = new ObjectMapper().readTree(run(exitCode, "resume", request, "--json"));
      assertEquals("FAILED", result.path("status").asText());
      assertEquals("FAILED", result.path("state").asText());
      assertEquals(exitCode, result.at("/error/exitCode").asInt());
      BackupFixtures.addRows(conn, t, 3, 1);
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
    }
  }

  private String run(int exitCode, String command, RestoreRequest request, String... options)
    throws Exception {
    return run(conf(), exitCode, command, request, options);
  }

  private String run(Configuration conf, int exitCode, String command, RestoreRequest request,
    String... options) throws Exception {
    List<String> args = new ArrayList<>(Arrays.asList(command, "--root",
      request.getBackupRoot().toString(), "--operation", operation));
    args.addAll(Arrays.asList(options));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int exit = ToolRunner.run(new Configuration(conf),
      new PhoenixBackupTool(new PrintStream(out), System.err), args.toArray(new String[0]));
    assertEquals(out.toString("UTF-8"), exitCode, exit);
    return out.toString("UTF-8");
  }

  private static void deleteSavedCatalog(RestoreRequest request) throws Exception {
    Path cells = request.getLayout().catalogCells();
    assertTrue(cells.getFileSystem(conf()).delete(cells, false));
  }

  private void resumeUntil(PhoenixConnection conn, Path root, RestoreHook hook) throws Exception {
    runUntilKilled(() -> new RestoreService(conn, conf(), hook).resume(root, operation));
  }

  private static void assertLateDropIsRefused(PhoenixConnection conn, String table, long original)
    throws Exception {
    byte[] key = ObjectRef.of(null, null, table).catalogKey();
    assertEquals(MetaDataProtos.MutationCode.NEWER_TABLE_FOUND,
      new PhoenixMetadataRemover(conn).dropCatalogRows(key, original + 1));
  }

  private RestoreRequest backup(PhoenixConnection conn, StorageMode mode, String... names)
    throws Exception {
    Path root = new Path(tmp.newFolder().toURI());
    BackupRequest request = new BackupRequest();
    request.setRoot(root.toString());
    request.setTables(Arrays.asList(names));
    request.setStorage(EnumSet.of(mode));
    Manifest manifest = new BackupService(conn, conf()).backup(request).getManifest();
    for (PhysicalTableEntry e : manifest.getPhysicalTables()) {
      snapshots.add(e.getSnapshot());
    }
    return new RestoreRequest(root, manifest.getBackupId(), names[0], NewIndexPolicy.DROP);
  }

  private static RestorePlan plan(PhoenixConnection conn, RestoreRequest request) throws Exception {
    RestorePlan plan = new RestorePlanner(conn, conf()).plan(request);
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
