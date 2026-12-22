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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.util.ToolRunner;
import org.apache.phoenix.backup.backup.BackupRequest;
import org.apache.phoenix.backup.backup.BackupService;
import org.apache.phoenix.backup.cli.PhoenixBackupTool;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.it.BackupFixtures;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.journal.model.RollbackState;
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
public class RestoreRollbackIT extends ParallelStatsDisabledIT {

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

  @Test
  public void restoresChangedSchemaRowsAndRemovedIndex() throws Exception {
    String t = generateUniqueName(), other = generateUniqueName(), extra = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      BackupFixtures.createTable(conn, other, 2);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t, other);
      BackupFixtures.addRows(conn, t, 4, 3);
      sql.execute("ALTER TABLE " + t + " ADD DISCOUNT INTEGER");
      sql.execute("CREATE INDEX " + extra + " ON " + t + " (NAME)");
      List<List<Object>> expected = BackupFixtures.readAll(conn, t);
      long old = conn.getTableNoCache(t).getSequenceNumber();
      RestoreService service = new RestoreService(conn, conf(), action -> {
        if (action.getPhase() == RestorePhase.VERIFY) {
          try {
            sql.execute("ALTER TABLE " + other + " ADD OTHER_COLUMN INTEGER");
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
          throw new IllegalStateException("injected");
        }
      });
      RestorePlan plan = plan(conn, request);
      BackupException failure =
        assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, j);
      assertEquals(failure.getMessage(), RollbackState.SUCCEEDED, j.getRollback());
      assertEquals(failure.getMessage(), RestorePhase.VERIFY, j.current().getPhase());
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      int exit = ToolRunner.run(new Configuration(conf()),
        new PhoenixBackupTool(new PrintStream(out), System.err), new String[] { "status",
          "--operation", operation, "--root", request.getBackupRoot().toString(), "--json" });
      assertEquals(out.toString("UTF-8"), 0, exit);
      JsonNode status = new ObjectMapper().readTree(out.toByteArray());
      assertEquals("FAILED", status.path("state").asText());
      assertEquals("SUCCEEDED", status.path("rollback").asText());
      assertFalse(status.path("rollbackRequired").asBoolean(true));
      assertEquals(6, j.getRollbackVerification().getPhoenixRowCount());
      assertEquals(1, j.getRollbackVerification().getIndexes().size());
      assertEquals(extra, conn.getTableNoCache(t).getIndexes().get(0).getName().getString());
      assertTrue(conn.getTableNoCache(t).getSequenceNumber() > old);
      assertEquals(expected, BackupFixtures.readAll(conn, t));
      assertTrue(sql.executeQuery("SELECT DISCOUNT FROM " + t).next());
      assertTrue(sql.executeQuery("SELECT OTHER_COLUMN FROM " + other).next());
      assertEquals(2, BackupFixtures.readAll(conn, other).size());
      // The table is still the one that was backed up, so the next restore needs no extra approval
      String retryId = BackupIds.newOperationId();
      try (RestoreSession retry =
        RestoreSession.start(conn, conf(), request, plan(conn, request), retryId)) {
        assertEquals(RestoreState.RUNNING, retry.getJournal().getState());
      }
    }
  }

  @Test
  public void repeatsAFailedRollback() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 4, 2);
      RestorePlan plan = plan(conn, request);
      Admin admin = getUtility().getAdmin();
      TableName foreign = TableName.valueOf(t);
      // Someone else's table takes the name between the drop and the snapshot restore
      RestoreService service = new RestoreService(conn, conf(), action -> {
        if (action.getPhase() == RestorePhase.RESTORE_SNAPSHOT) {
          try {
            trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
            admin.deleteTable(foreign);
            admin.createTable(TableDescriptorBuilder.newBuilder(foreign)
              .setColumnFamily(ColumnFamilyDescriptorBuilder.of("0")).build());
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        }
      });
      BackupException failure =
        assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      assertEquals(BackupErrorCode.PARTIAL, failure.getCode());
      assertTrue(failure.getNextStep(), failure.getNextStep().contains("resume"));
      assertTrue("a foreign table must stay as it is", admin.isTableEnabled(foreign));
      RestoreService plain = new RestoreService(conn, conf());
      assertThrows(BackupException.class, () -> plain.resume(request.getBackupRoot(), operation));
      assertTrue(admin.isTableEnabled(foreign));

      admin.disableTable(foreign);
      admin.deleteTable(foreign);
      RestoreJournal j = plain.resume(request.getBackupRoot(), operation);
      assertEquals(RestoreState.FAILED, j.getState());
      assertEquals(RollbackState.SUCCEEDED, j.getRollback());
      assertEquals(5, BackupFixtures.readAll(conn, t).size());
      BackupFixtures.addRows(conn, t, 6, 1);
      assertEquals(6, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void repeatedRollbackWaitsForACloneThatStillRuns() throws Exception {
    String t = generateUniqueName();
    TableName table = TableName.valueOf(t);
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      // HBase needs a few seconds to clone this many regions
      sql.execute("CREATE TABLE " + t + " (ID INTEGER PRIMARY KEY, V VARCHAR) SALT_BUCKETS = 60");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      String snapshot = snapshots.get(0);
      sql.execute("DROP TABLE " + t);
      Admin admin = getUtility().getAdmin();
      removeFixtureStorage(admin, table);
      RestorePlan plan = plan(conn, request);
      JournalStore store = new JournalStore(conf(), request.getBackupRoot());
      try (RestoreSession session = RestoreSession.start(conn, conf(), request, plan, operation)) {
        session.beginNext();
        while (session.getJournal().current().getPhase() != RestorePhase.RESTORE_SNAPSHOT) {
          session.confirm(null);
          session.beginNext();
        }
        session.markSnapshotStarted();
        // Killed while it waited for the clone
        session.beginRollback("test");
      }
      Future<Void> clone = admin.cloneSnapshotAsync(snapshot, table);
      RestoreJournal j =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      assertEquals(RollbackState.SUCCEEDED, j.getRollback());
      assertTrue(store.find(operation).isReverted());
      try {
        clone.get(2, TimeUnit.MINUTES);
      } catch (ExecutionException e) {
        // The rollback may delete the table before this answer arrives
      }
      assertFalse("the clone must not outlive the rollback", admin.tableExists(table));
    }
  }

  @Test
  public void repeatedRollbackAcceptsATableThatHBaseIsStillCloning() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      // HBase needs a few seconds to clone this many regions
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME) SALT_BUCKETS = 60");
      RestorePlan plan = plan(conn, request);
      RestoreService service = new RestoreService(conn, conf(), action -> {
        if (action.getPhase() == RestorePhase.RESTORE_SNAPSHOT) {
          throw new KilledWorker();
        }
      });
      assertThrows(KilledWorker.class, () -> service.restore(request, plan, operation));
      JournalStore store = new JournalStore(conf(), request.getBackupRoot());
      trackSafety(request, store.find(operation));
      Admin admin = getUtility().getAdmin();
      assertFalse(admin.tableExists(TableName.valueOf(index)));
      // The first rollback was killed while it waited for the clone of the removed index
      try (RestoreSession session = RestoreSession.resume(store, operation)) {
        session.beginRollback("test");
      }
      String safety = snapshots.stream().filter(name -> name.endsWith(index)).findFirst().get();
      Future<Void> clone = admin.cloneSnapshotAsync(safety, TableName.valueOf(index));
      RestoreJournal j =
        new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      clone.get(2, TimeUnit.MINUTES);
      assertEquals(RollbackState.SUCCEEDED, j.getRollback());
      assertTrue(j.getRollbackVerification().getWarnings().toString(),
        j.getRollbackVerification().getWarnings().isEmpty());
      BackupFixtures.addRows(conn, t, 4, 1);
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
      assertEquals(1, conn.getTableNoCache(t).getIndexes().size());
    }
  }

  private static class KilledWorker extends Error {
  }

  @Test
  public void rollbackOfDroppedTableRemovesOnlyNewClones() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      sql.execute("DROP TABLE " + t);
      Admin admin = getUtility().getAdmin();
      removeFixtureStorage(admin, TableName.valueOf(index));
      removeFixtureStorage(admin, TableName.valueOf(t));
      RestorePlan plan = plan(conn, request);
      RestoreService service = new RestoreService(conn, conf(), action -> {
        if (action.getPhase() == RestorePhase.VERIFY) {
          throw new IllegalStateException("injected");
        }
      });
      BackupException failure =
        assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      assertEquals(failure.getMessage(), RollbackState.SUCCEEDED, j.getRollback());
      assertEquals(RestorePhase.VERIFY, j.current().getPhase());
      assertTrue(j.getRollbackVerification().isAbsent());
      assertFalse(admin.tableExists(TableName.valueOf(t)));
      assertFalse(admin.tableExists(TableName.valueOf(index)));
      assertThrows(org.apache.phoenix.schema.TableNotFoundException.class,
        () -> conn.getTableNoCache(t));
      assertThrows(org.apache.phoenix.schema.TableNotFoundException.class,
        () -> conn.getTableNoCache(index));
    }
  }

  @Test
  public void restoresOriginalAfterPartialCatalogRegistration() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      sql.execute("DROP INDEX " + index + " ON " + t);
      removeFixtureStorage(getUtility().getAdmin(), TableName.valueOf(index));
      BackupFixtures.addRows(conn, t, 4, 2);
      RestorePlan plan = plan(conn, request);
      RestoreService service = new RestoreService(conn, conf(), action -> {
        if (action.getPhase() == RestorePhase.WRITE_METADATA && index.equals(action.getObject())) {
          throw new IllegalStateException("before index registration");
        }
      });
      BackupException failure =
        assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, j);
      assertEquals(failure.getMessage(), RollbackState.SUCCEEDED, j.getRollback());
      assertEquals(RestorePhase.WRITE_METADATA, j.current().getPhase());
      assertEquals(index, j.current().getObject());
      assertEquals(5, BackupFixtures.readAll(conn, t).size());
      assertTrue(conn.getTableNoCache(t).getIndexes().isEmpty());
      assertFalse(getUtility().getAdmin().tableExists(TableName.valueOf(index)));
    }
  }

  @Test
  public void missingSafetySnapshotKeepsTargetOffline() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestorePlan plan = plan(conn, request);
      RestoreService service = new RestoreService(conn, conf(), action -> {
        if (action.getPhase() == RestorePhase.VERIFY) {
          try {
            RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(operation);
            trackSafety(request, j);
            getUtility().getAdmin().deleteSnapshot(snapshots.get(snapshots.size() - 1));
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
          throw new IllegalStateException("injected");
        }
      });
      BackupException failure =
        assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      assertEquals(failure.getMessage(), BackupErrorCode.PARTIAL, failure.getCode());
      assertEquals(RollbackState.FAILED, j.getRollback());
      assertTrue(j.getRollbackError(), j.getRollbackError().contains("not in the cluster"));
      assertTrue(getUtility().getAdmin().isTableDisabled(TableName.valueOf(t)));
      assertTrue("resume must repeat the rollback", j.isRollbackRequired());
    }
  }

  @Test
  public void rollsBackWhenIndexesCannotBeChecked() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 4, 2);
      RestorePlan plan = plan(conn, request);
      Configuration noMapReduce = new Configuration(conf());
      noMapReduce.set("mapreduce.framework.name", "none");
      BackupException failure = assertThrows(BackupException.class,
        () -> new RestoreService(conn, noMapReduce).restore(request, plan, operation));
      RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, j);
      assertEquals(failure.getMessage(), RollbackState.SUCCEEDED, j.getRollback());
      String warning = j.getRollbackVerification().getWarnings().toString();
      assertTrue(warning, warning.contains("weren't checked"));
      BackupFixtures.addRows(conn, t, 6, 1);
      assertEquals(6, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void failureBeforeTheDropRemovesImportedSnapshots() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.EXPORT, t);
      RestorePlan plan = plan(conn, request);
      Admin admin = getUtility().getAdmin();
      Pattern ofThisRestore = Pattern.compile(".*" + Pattern.quote(operation));
      int[] imported = new int[1];
      RestoreService service = new RestoreService(conn, conf(), action -> {
        if (action.getPhase() == RestorePhase.DISABLE) {
          try {
            imported[0] = admin.listSnapshots(ofThisRestore).size();
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
          throw new IllegalStateException("injected");
        }
      });
      assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      assertEquals(1, imported[0]);
      assertTrue(admin.listSnapshots(ofThisRestore).isEmpty());
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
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
    return new RestoreRequest(root, manifest.getBackupId(), names[0], false, NewIndexPolicy.DROP);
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
