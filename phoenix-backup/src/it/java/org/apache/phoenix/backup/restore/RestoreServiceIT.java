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

import static org.apache.phoenix.backup.restore.RestoreHook.before;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.SYSTEM_CATALOG_NAME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.util.ToolRunner;
import org.apache.phoenix.backup.backup.BackupRequest;
import org.apache.phoenix.backup.backup.BackupService;
import org.apache.phoenix.backup.backup.SnapshotManager;
import org.apache.phoenix.backup.cli.PhoenixBackupTool;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.it.BackupFixtures;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.journal.model.RollbackState;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.backup.restore.planner.NewIndexPolicy;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestorePlanner;
import org.apache.phoenix.backup.restore.planner.RestoreRequest;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.backup.verify.TableVerifier;
import org.apache.phoenix.end2end.ParallelStatsDisabledIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.query.DelegateConnectionQueryServices;
import org.apache.phoenix.schema.PIndexState;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.util.SchemaUtil;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

@Category(ParallelStatsDisabledTest.class)
public class RestoreServiceIT extends ParallelStatsDisabledIT {

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();
  private final List<String> snapshots = Collections.synchronizedList(new ArrayList<>());
  private final String operation = BackupIds.newOperationId();

  @After
  public void cleanup() throws Exception {
    Admin admin = getUtility().getAdmin();
    for (String name : snapshots) {
      if (SnapshotManager.find(admin, name) != null) {
        admin.deleteSnapshot(name);
      }
    }
  }

  @Test
  public void verificationFailureReopensOriginalTable() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestoreService service = new RestoreService(conn, conf(), before(RestorePhase.VERIFY, () -> {
        throw new IllegalStateException("interrupted verification");
      }));
      RestorePlan plan = plan(conn, request);
      BackupException failure =
        assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, j);
      assertEquals(failure.getMessage(), RestorePhase.VERIFY, j.current().getPhase());
      assertEquals(RestoreState.FAILED, j.getState());
      assertEquals(j.getError(), RollbackState.SUCCEEDED, j.getRollback());
      assertTrue(getUtility().getAdmin().isTableEnabled(TableName.valueOf(t)));
    }
  }

  @Test
  public void keepsCatalogRowsAndDataOfOtherTables() throws Exception {
    String t = generateUniqueName(), saved = generateUniqueName(), later = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTableWithAllIndexes(conn, t, 5);
      BackupFixtures.createTableWithAllIndexes(conn, saved, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t, saved);
      BackupFixtures.addRows(conn, t, 6, 2);
      sql.execute("ALTER TABLE " + t + " ADD DISCOUNT INTEGER");
      BackupFixtures.addRows(conn, saved, 4, 2);
      sql.execute("ALTER TABLE " + saved + " ADD OTHER_COLUMN INTEGER");
      BackupFixtures.createTableWithAllIndexes(conn, later, 4);
      List<List<Object>> savedRows = BackupFixtures.readAll(conn, saved);
      List<List<Object>> laterRows = BackupFixtures.readAll(conn, later);
      List<String> catalog = readCatalogWithout(t);

      RestorePlan plan = plan(conn, request);
      RestoreJournal journal = new RestoreService(conn, conf()).restore(request, plan, operation);
      trackSafety(request, journal);

      assertEquals(RestoreState.COMPLETE, journal.getState());
      assertEquals(catalog, readCatalogWithout(t));
      assertEquals(savedRows, BackupFixtures.readAll(conn, saved));
      assertEquals(laterRows, BackupFixtures.readAll(conn, later));
    }
  }

  @Test
  public void restoresAlteredTargetAndIndexesOnly() throws Exception {
    String t = generateUniqueName(), other = generateUniqueName(), extra = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTableWithAllIndexes(conn, t, 5);
      BackupFixtures.createTable(conn, other, 2);
      List<List<Object>> expected = BackupFixtures.readAll(conn, t);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t, other);
      BackupFixtures.addRows(conn, t, 6, 2);
      BackupFixtures.addRows(conn, other, 3, 2);
      sql.execute("ALTER TABLE " + t + " ADD DISCOUNT INTEGER");
      sql.execute("CREATE INDEX " + extra + " ON " + t + " (NAME)");
      long version = conn.getTableNoCache(t).getSequenceNumber();
      RestorePlan plan = plan(conn, request);
      RestoreService service = new RestoreService(conn, conf(), before(SwitchStep.REMOVE_DEFINITION,
          () -> sql.execute("ALTER TABLE " + other + " ADD OTHER_COLUMN INTEGER")));
      RestoreJournal j = service.restore(request, plan, operation);
      trackSafety(request, j);
      assertEquals(RestoreState.COMPLETE, j.getState());
      assertEquals(safetyBackupId(j), j.getSafetyBackupId());
      assertEquals(5, j.getVerification().getPhoenixRowCount());
      assertEquals(4, j.getVerification().getIndexes().size());
      assertTrue(conn.getTableNoCache(t).getSequenceNumber() > version);
      assertFalse(getUtility().getAdmin().tableExists(TableName.valueOf(extra)));
      assertEquals(expected, BackupFixtures.readAll(conn, t));
      assertThrows(java.sql.SQLException.class,
        () -> sql.executeQuery("SELECT DISCOUNT FROM " + t));
      assertTrue(sql.executeQuery("SELECT OTHER_COLUMN FROM " + other).next());
      assertEquals(4, BackupFixtures.readAll(conn, other).size());
    }
  }

  @Test
  public void restoresDroppedButNotRecreatedTableViaCli() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      sql.execute("DROP TABLE " + t);
      removeFixtureStorage(getUtility().getAdmin(), TableName.valueOf(t));
      sql.execute("CREATE TABLE " + t + " (K VARCHAR PRIMARY KEY, DISCOUNT INTEGER)");
      sql.execute("UPSERT INTO " + t + " VALUES ('new', 1)");
      conn.commit();
      String refused = restoreViaCli(3, request).toString();
      assertTrue(refused, refused.contains("was dropped and created again"));
      try (ResultSet rows = sql.executeQuery("SELECT DISCOUNT FROM " + t + " WHERE K = 'new'")) {
        assertTrue("the new table must stay as it is", rows.next());
      }

      sql.execute("DROP TABLE " + t);
      removeFixtureStorage(getUtility().getAdmin(), TableName.valueOf(t));
      String id = restoreViaCli(0, request).path("operationId").asText();
      RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(id);
      trackSafety(request, j);
      assertEquals(RestoreState.COMPLETE, j.getState());
      assertTrue(j.isPreviouslyAbsent());
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void refusesPlanWithConflicts() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest drop = backup(conn, StorageMode.IN_CLUSTER, t);
      sql.execute("CREATE INDEX " + generateUniqueName() + " ON " + t + " (NAME)");
      RestoreRequest request =
          new RestoreRequest(drop.getBackupRoot(), drop.getBackupId(), t, NewIndexPolicy.FAIL);
      RestorePlan plan = new RestorePlanner(conn, conf()).plan(request);
      BackupException refused = assertThrows(BackupException.class,
          () -> new RestoreService(conn, conf()).restore(request, plan, operation));
      assertEquals(BackupErrorCode.CONFLICT, refused.getCode());
      assertTrue(refused.getMessage(),
          refused.getMessage().contains("plan has unresolved conflicts"));
      assertTrue(getUtility().getAdmin().isTableEnabled(TableName.valueOf(t)));
    }
  }

  @Test
  public void rebuildsIndexThatDidNotMatchInBackup() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      try (Table table = conn.getQueryServices().getTable(TableName.valueOf(index).getName());
        ResultScanner rows = table.getScanner(new Scan())) {
        table.delete(new Delete(rows.next().getRow()));
      }
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestoreJournal j =
        new RestoreService(conn, conf()).restore(request, plan(conn, request), operation);
      trackSafety(request, j);
      assertEquals(RestoreState.COMPLETE, j.getState());
      assertTrue(j.getVerification().getIndexes().get(0).isRebuilt());
      assertEquals(Collections.singleton(index), j.getRebuiltIndexes());
      Admin admin = getUtility().getAdmin();
      assertFalse(admin.getDescriptor(TableName.valueOf(index)).isReadOnly());
      BackupFixtures.addRows(conn, t, 4, 1);
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void restoresTableThatWasDisabledInHBase() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      TableName physical = TableName.valueOf(t);
      Admin admin = getUtility().getAdmin();
      admin.disableTable(physical);
      String failed = BackupIds.newOperationId();
      RestoreService failing = new RestoreService(conn, conf(), before(RestorePhase.VERIFY, () -> {
        throw new IllegalStateException("injected");
      }));
      assertThrows(BackupException.class,
        () -> failing.restore(request, plan(conn, request), failed));
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(failed));
      assertTrue("rollback keeps it disabled", admin.isTableDisabled(physical));
      RestoreJournal j =
        new RestoreService(conn, conf()).restore(request, plan(conn, request), operation);
      trackSafety(request, j);
      assertTrue(admin.isTableEnabled(physical));
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void failureBeforeAndAfterDropReopensOriginalTable() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      for (RestorePhase restorePhase : new RestorePhase[] { RestorePhase.SAFETY_BACKUP,
          RestorePhase.SWITCH }) {
        String id = BackupIds.newOperationId();
        RestorePlan plan = plan(conn, request);
        RestoreHook.Action fail = () -> {
          throw new IllegalStateException("injected");
        };
        RestoreService service = new RestoreService(conn, conf(),
            restorePhase == RestorePhase.SAFETY_BACKUP
            ? before(restorePhase, fail)
            : before(SwitchStep.RESTORE_DATA, fail));
        BackupException failure =
          assertThrows(BackupException.class, () -> service.restore(request, plan, id));
        RestoreJournal j = new JournalStore(conf(), request.getBackupRoot()).find(id);
        trackSafety(request, j);
        assertEquals(RestoreState.FAILED, j.getState());
        assertEquals(restorePhase, j.current().getPhase());
        if (restorePhase == RestorePhase.SAFETY_BACKUP) {
          assertEquals(3, BackupFixtures.readAll(conn, t).size());
        } else {
          assertEquals(j.getError(), BackupErrorCode.INTERNAL, failure.getCode());
          assertEquals(safetyBackupId(j), j.getSafetyBackupId());
          assertEquals(j.getError(), RollbackState.SUCCEEDED, j.getRollback());
          assertEquals(3, BackupFixtures.readAll(conn, t).size());
        }
      }
    }
  }

  @Test
  public void regionsCannotSplitUntilTableIsReleased() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 6);
      Admin admin = getUtility().getAdmin();
      TableDescriptor original = admin.getDescriptor(TableName.valueOf(t));
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestoreJournal journal = new RestoreService(conn, conf(),
          before(RestorePhase.VERIFY, () -> assertThrows(Exception.class, () -> split(t)))).restore(
          request, plan(conn, request), operation);
      trackSafety(request, journal);
      assertEquals(RestoreState.COMPLETE, journal.getState());
      assertEquals(original, admin.getDescriptor(TableName.valueOf(t)));
      split(t);
      assertEquals(6, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void keepsReadOnlyAndSplitSettingsOfTable() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      Admin admin = getUtility().getAdmin();
      TableName table = TableName.valueOf(t);
      admin.modifyTable(TableDescriptorBuilder.newBuilder(admin.getDescriptor(table))
        .setReadOnly(true).setSplitEnabled(false).build());
      TableDescriptor original = admin.getDescriptor(table);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestoreJournal journal =
        new RestoreService(conn, conf()).restore(request, plan(conn, request), operation);
      trackSafety(request, journal);
      assertEquals(RestoreState.COMPLETE, journal.getState());
      assertEquals(original, admin.getDescriptor(table));
    }
  }

  @Test
  public void restoresTableWithRegionReplicas() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      sql.execute(
        "CREATE TABLE " + t + " (ID INTEGER PRIMARY KEY, NAME VARCHAR) REGION_REPLICATION=2");
      sql.execute("UPSERT INTO " + t + " VALUES (1, 'saved')");
      conn.commit();
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      sql.execute("UPSERT INTO " + t + " VALUES (2, 'later')");
      conn.commit();
      RestoreJournal journal =
        new RestoreService(conn, conf()).restore(request, plan(conn, request), operation);
      trackSafety(request, journal);
      assertEquals(RestoreState.COMPLETE, journal.getState());
      assertEquals(1, journal.getVerification().getPhoenixRowCount());
    }
  }

  @Test
  public void regionSplitBeforeDisableLeavesTableOnline() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 6);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestorePlan plan = plan(conn, request);
      RestoreService service =
          new RestoreService(conn, conf(), before(RestorePhase.SAFETY_BACKUP, () -> split(t)));
      BackupException failure =
        assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      assertEquals(failure.getMessage(), BackupErrorCode.CONFLICT, failure.getCode());
      assertTrue(new JournalStore(conf(), request.getBackupRoot()).find(operation).isReverted());
      BackupFixtures.addRows(conn, t, 7, 1);
      assertEquals(7, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void restoresTableDroppedTwiceThatHadLocalIndex() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      String ddl = "CREATE TABLE " + t + " (ID INTEGER PRIMARY KEY, A INTEGER, B INTEGER)";
      sql.execute(ddl);
      sql.execute("CREATE LOCAL INDEX " + index + "_A ON " + t + " (A)");
      sql.execute("CREATE LOCAL INDEX " + index + "_B ON " + t + " (B)");
      sql.execute("UPSERT INTO " + t + " VALUES (1, 2, 3)");
      conn.commit();
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      sql.execute("DROP TABLE " + t);
      removeFixtureStorage(getUtility().getAdmin(), TableName.valueOf(t));
      sql.execute(ddl);
      sql.execute("CREATE LOCAL INDEX " + index + "_A ON " + t + " (A)");
      sql.execute("DROP TABLE " + t);
      removeFixtureStorage(getUtility().getAdmin(), TableName.valueOf(t));

      RestoreJournal journal =
        new RestoreService(conn, conf()).restore(request, plan(conn, request), operation);
      trackSafety(request, journal);
      assertEquals(RestoreState.COMPLETE, journal.getState());
      // Its ID must not repeat one of the restored indexes
      sql.execute("CREATE LOCAL INDEX " + index + "_C ON " + t + " (A, B)");
      long distinct = conn.getTableNoCache(t).getIndexes().stream().map(PTable::getViewIndexId)
        .distinct().count();
      assertEquals(3, distinct);
    }
  }

  @Test
  public void warnsAboutClientsThatCacheDefinition() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      // Clients remember the definition from before the restore, so its setting counts too
      sql.execute("ALTER TABLE " + t + " SET UPDATE_CACHE_FREQUENCY=900000");
      List<String> warnings = restoreAndGetWarnings(conn, request);
      assertEquals(warnings.toString(), 1, warnings.size());
      assertTrue(warnings.toString(), warnings.get(0).contains("for up to 900 seconds"));

      // The restored table has the default setting again
      assertEquals(Collections.emptyList(), restoreAndGetWarnings(conn, request));

      sql.execute("ALTER TABLE " + t + " SET UPDATE_CACHE_FREQUENCY=NEVER");
      RestoreRequest cachedForever = backup(conn, StorageMode.IN_CLUSTER, t);
      warnings = restoreAndGetWarnings(conn, cachedForever);
      assertEquals(warnings.toString(), 1, warnings.size());
      assertTrue(warnings.toString(), warnings.get(0).contains("until they are restarted"));
    }
  }

  @Test
  public void missingLocalIndexRowsInBackupOnlyWarn() throws Exception {
    checkWrongLocalIndexOnlyWarns("L#0", "2 missing, 0 invalid and 0 extra index rows");
  }

  @Test
  public void extraLocalIndexRowsInBackupOnlyWarn() throws Exception {
    checkWrongLocalIndexOnlyWarns("0", "0 missing, 2 invalid and 0 extra index rows");
  }


  @Test
  public void restoresDifferentTablesAtSameTime() throws Exception {
    List<String> tables = Arrays.asList(generateUniqueName(), generateUniqueName());
    // Both restores change the catalog and the storage while the other one isn't finished
    CyclicBarrier together = new CyclicBarrier(2);
    ExecutorService workers = Executors.newFixedThreadPool(2);
    try {
      List<Future<RestoreJournal>> restores = new ArrayList<>();
      for (String t : tables) {
        restores.add(workers.submit(() -> {
          try (PhoenixConnection conn = connect()) {
            BackupFixtures.createTableWithAllIndexes(conn, t, 5);
            List<List<Object>> expected = BackupFixtures.readAll(conn, t);
            RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
            BackupFixtures.addRows(conn, t, 6, 2);
            RestoreService service = new RestoreService(conn, conf(), new RestoreListener() {
              @Override
              public void beforePhase(RestorePhase phase) {
                if (phase == RestorePhase.SWITCH || phase == RestorePhase.VERIFY) {
                  try {
                    together.await(2, TimeUnit.MINUTES);
                  } catch (Exception e) {
                    throw new IllegalStateException("the other restore isn't running", e);
                  }
                }
              }
            });
            RestoreJournal journal =
                service.restore(request, plan(conn, request), BackupIds.newOperationId());
            trackSafety(request, journal);
            assertEquals(expected, BackupFixtures.readAll(conn, t));
            return journal;
          }
        }));
      }
      for (Future<RestoreJournal> restore : restores) {
        RestoreJournal journal = restore.get(5, TimeUnit.MINUTES);
        assertEquals(RestoreState.COMPLETE, journal.getState());
        assertEquals(4, journal.getVerification().getIndexes().size());
      }
    } finally {
      workers.shutdownNow();
    }
  }

  @Test
  public void restoresMissingTableFromExportAndDeletesOnlyItsImport() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 5);
      List<List<Object>> expected = BackupFixtures.readAll(conn, t);
      RestoreRequest request = backup(conn, StorageMode.EXPORT, t);
      Admin admin = getUtility().getAdmin();
      String foreign = "IMPORT_OF_SOMEONE_ELSE_" + t;
      admin.snapshot(foreign, TableName.valueOf(t));
      snapshots.add(foreign);
      sql.execute("DROP TABLE " + t);
      removeFixtureStorage(admin, TableName.valueOf(t));
      Pattern ofThisRestore = Pattern.compile(".*" + Pattern.quote(operation) + "-.*");
      int[] imported = new int[1];
      RestoreJournal journal = new RestoreService(conn, conf(), before(RestorePhase.VERIFY,
          () -> imported[0] = admin.listSnapshots(ofThisRestore).size())).restore(request,
          plan(conn, request), operation);
      assertEquals(RestoreState.COMPLETE, journal.getState());
      assertEquals(1, imported[0]);
      assertTrue(admin.listSnapshots(ofThisRestore).isEmpty());
      assertTrue((SnapshotManager.find(admin, foreign) != null));
      assertEquals(expected, BackupFixtures.readAll(conn, t));
    }
  }

  @Test
  public void tableAlteredBeforeSwitchGoesBackOnline() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); PhoenixConnection other = connect();
        Statement ddl = other.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 4, 2);
      for (String change : new String[] { "ALTER TABLE " + t + " ADD CLIENT_COLUMN VARCHAR",
          "CREATE INDEX " + index + " ON " + t + " (NAME)" }) {
        String id = BackupIds.newOperationId();
        RestoreService service =
            new RestoreService(conn, conf(), before(SwitchStep.REMOVE_DEFINITION, () -> {
              try {
                ddl.execute(change);
              } catch (SQLException e) {
                // The index is registered, but can't be filled while the table is offline
                assertTrue(e.toString(), change.startsWith("CREATE INDEX"));
              }
            }));
        BackupException failure = assertThrows(BackupException.class,
            () -> service.restore(request, plan(conn, request), id));
        RestoreJournal journal = new JournalStore(conf(), request.getBackupRoot()).find(id);
        trackSafety(request, journal);
        assertEquals(failure.getMessage(), BackupErrorCode.CONFLICT, failure.getCode());
        assertEquals(RestoreState.FAILED, journal.getState());
        assertTrue(change, getUtility().getAdmin().isTableEnabled(TableName.valueOf(t)));
        assertEquals(5, BackupFixtures.readAll(conn, t).size());
      }
    }
  }

  @Test
  public void indexCreatedDuringCheckDoesNotFailRestore() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName(), added = generateUniqueName();
    try (PhoenixConnection conn = connect(); PhoenixConnection other = connect();
        Statement ddl = other.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      ddl.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 4, 2);
      RestoreJournal journal = new RestoreService(conn, conf(), before(RestorePhase.VERIFY, () -> {
        ddl.execute("CREATE INDEX " + added + " ON " + t + " (AMOUNT)");
      })).restore(request, plan(conn, request), operation);
      trackSafety(request, journal);
      assertEquals(RestoreState.COMPLETE, journal.getState());
      assertEquals(3, BackupFixtures.readAll(conn, t).size());
      assertEquals(PIndexState.ACTIVE, conn.getTableNoCache(added).getIndexState());
    }
  }

  @Test
  public void indexDisabledAfterPlanningStopsRestore() throws Exception {
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME)");
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      Admin admin = getUtility().getAdmin();
      BackupException failure = failBeforeSwitch(conn, request,
          before(RestorePhase.PREPARE, () -> admin.disableTable(TableName.valueOf(index))));
      assertEquals(failure.getMessage(), BackupErrorCode.CONFLICT, failure.getCode());
      assertTrue(failure.getMessage(), failure.getMessage().contains("went offline"));
      assertTrue(admin.isTableEnabled(TableName.valueOf(t)));
      assertTrue("someone wanted it offline", admin.isTableDisabled(TableName.valueOf(index)));
      admin.enableTable(TableName.valueOf(index));
    }
  }

  @Test
  public void replacedSnapshotStopsRestoreBeforeTableGoesOffline() throws Exception {
    String t = generateUniqueName(), other = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      BackupFixtures.createTable(conn, other, 1);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      Admin admin = getUtility().getAdmin();
      String snapshot = snapshots.get(0);
      BackupException failure =
          failBeforeSwitch(conn, request, before(RestorePhase.SAFETY_BACKUP, () -> {
            admin.deleteSnapshot(snapshot);
            admin.snapshot(snapshot, TableName.valueOf(other));
          }));
      assertEquals(failure.getMessage(), BackupErrorCode.BACKUP_CORRUPT, failure.getCode());
      assertTrue(admin.isTableEnabled(TableName.valueOf(t)));
      BackupFixtures.addRows(conn, t, 4, 1);
      assertEquals(4, BackupFixtures.readAll(conn, t).size());
    }
  }

  @Test
  public void allowsWritesAlthoughImportedSnapshotCannotBeDeleted() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      RestoreRequest request = backup(conn, StorageMode.EXPORT, t);
      PhoenixConnection failing =
          new PhoenixConnection(withoutSnapshotDeletion(conn.getQueryServices()), conn.getURL(),
              new Properties());
      BackupException failure = assertThrows(BackupException.class,
          () -> new RestoreService(failing, conf()).restore(request, plan(conn, request),
              operation));
      assertEquals(failure.getMessage(), BackupErrorCode.PARTIAL, failure.getCode());
      trackSafety(request, new JournalStore(conf(), request.getBackupRoot()).find(operation));
      BackupFixtures.addRows(conn, t, 4, 1);
      assertEquals(4, BackupFixtures.readAll(conn, t).size());

      RestoreJournal j =
          new RestoreService(conn, conf()).resume(request.getBackupRoot(), operation);
      assertEquals("resume must keep the new rows", 4, BackupFixtures.readAll(conn, t).size());
      String imported = BackupIds.importedSnapshotName(snapshots.get(0),
          BackupIds.uniqueOperationId(operation, j.getToken()));
      assertFalse((SnapshotManager.find(getUtility().getAdmin(), imported) != null));
    }
  }

  @Test
  public void restoresTableWithMobColumns() throws Exception {
    // HBase keeps large values of such a table in one more region, which isn't listed
    String t = generateUniqueName();
    TableName table = TableName.valueOf(t);
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, t, 3);
      Admin admin = getUtility().getAdmin();
      ColumnFamilyDescriptor family = admin.getDescriptor(table).getColumnFamilies()[0];
      admin.modifyColumnFamily(table,
          ColumnFamilyDescriptorBuilder.newBuilder(family).setMobEnabled(true).setMobThreshold(2)
              .build());
      List<List<Object>> expected = BackupFixtures.readAll(conn, t);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      BackupFixtures.addRows(conn, t, 4, 2);
      assertEquals(Collections.emptyList(), restoreAndGetWarnings(conn, request));
      assertEquals(expected, BackupFixtures.readAll(conn, t));
    }
  }

  @Test
  public void wrongColumnDefinitionFailsRestore() throws Exception {
    // The data is right, but Phoenix looks for the values of two columns in each other's place
    // Row counts are still equal then
    String t = generateUniqueName(), index = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 3);
      sql.execute("CREATE INDEX " + index + " ON " + t + " (NAME) INCLUDE (NOTE)");
      List<List<Object>> expected = BackupFixtures.readAll(conn, t);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      RestoreService service = new RestoreService(conn, conf(), before(RestorePhase.VERIFY,
          () -> BackupFixtures.swapColumnQualifiers(conn, t, "NAME", "NOTE")));
      RestorePlan plan = plan(conn, request);
      BackupException failure =
          assertThrows(BackupException.class, () -> service.restore(request, plan, operation));
      assertTrue(failure.getMessage(), failure.getMessage().contains("column \"0\".\"NAME\""));
      RestoreJournal journal = new JournalStore(conf(), request.getBackupRoot()).find(operation);
      trackSafety(request, journal);
      assertEquals(journal.getError(), RollbackState.SUCCEEDED, journal.getRollback());
      // The index must not be rebuilt from values that were read from the wrong place
      assertEquals(Collections.emptySet(), journal.getRebuiltIndexes());
      assertEquals(expected, BackupFixtures.readAll(conn, t));
    }
  }

  @Test
  public void returnsSameValuesAfterRestoreAndClone() throws Exception {
    checkValues("");
  }

  @Test
  public void returnsSameValuesFromSingleCellStorage() throws Exception {
    checkValues("IMMUTABLE_ROWS=true, COLUMN_ENCODED_BYTES=2,"
        + " IMMUTABLE_STORAGE_SCHEME=SINGLE_CELL_ARRAY_WITH_OFFSETS");
  }

  @Test
  public void restoresTableWithUnreadableValues() throws Exception {
    String t = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      sql.execute(
          "CREATE TABLE " + t + " (K VARCHAR PRIMARY KEY, V BIGINT) COLUMN_ENCODED_BYTES=0");
      sql.execute("UPSERT INTO " + t + " VALUES ('bad', 1)");
      conn.commit();
      try (Table table = getUtility().getConnection().getTable(TableName.valueOf(t))) {
        table.put(new Put(Bytes.toBytes("bad")).addColumn(Bytes.toBytes("0"), Bytes.toBytes("V"),
            Bytes.toBytes("text")));
      }
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);
      List<String> warnings = restoreAndGetWarnings(conn, request);
      assertEquals(warnings.toString(), 1, warnings.size());
      assertTrue(warnings.toString(), warnings.get(0).contains("cannot read column V"));
    }
  }

  private void checkLocalIndexWarning(PhoenixConnection conn, String table, List<String> warnings,
      String difference) throws Exception {
    assertEquals(warnings.toString(), 1, warnings.size());
    String warning = warnings.get(0);
    assertTrue(warning, warning.contains(difference));
    TableVerifier verifier = new TableVerifier(conn, conf());
    assertFalse("verify still reports it", verifier.verify(table).passed());
    String index = SchemaUtil.getTableNameFromFullName(warning.substring(0, warning.indexOf(':')));
    try (Statement sql = conn.createStatement()) {
      sql.execute("DROP INDEX " + index + " ON " + table);
      sql.execute("CREATE LOCAL INDEX " + index + " ON " + table + " (NAME)");
    }
    assertEquals(Collections.emptyList(), verifier.verify(table).errors());
  }

  private List<String> restoreAndGetWarnings(PhoenixConnection conn, RestoreRequest request)
      throws Exception {
    RestoreJournal journal = new RestoreService(conn, conf()).restore(request, plan(conn, request),
        BackupIds.newOperationId());
    trackSafety(request, journal);
    return journal.getVerification().getWarnings();
  }

  /** Reads all rows from the table itself, and checks that its index returns the same */
  private static List<String> readValues(Statement sql, String table) throws Exception {
    List<List<String>> results = new ArrayList<>();
    for (String hint : Arrays.asList("/*+ NO_INDEX */", "")) {
      List<String> rows = new ArrayList<>();
      try (ResultSet rs = sql.executeQuery(
          "SELECT " + hint + " ID, A, B, F.C FROM " + table + " ORDER BY ID")) {
        while (rs.next()) {
          rows.add(
              rs.getObject(1) + " " + rs.getObject(2) + " " + rs.getObject(3) + " " + rs.getObject(
                  4));
        }
      }
      results.add(rows);
    }
    assertEquals(results.get(0), results.get(1));
    return results.get(0);
  }

  private static JsonNode restoreViaCli(int expectedExit, RestoreRequest request) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int exit = ToolRunner.run(new Configuration(conf()),
        new PhoenixBackupTool(new PrintStream(out), System.err),
        new String[] { "restore", "--execute", "--json", "--table", request.getTable(), "--root",
            request.getBackupRoot().toString(), "--backup", request.getBackupId() });
    assertEquals(out.toString("UTF-8"), expectedExit, exit);
    return new ObjectMapper().readTree(out.toByteArray());
  }

  /**
   * Phoenix doesn't store DEFAULT values that were not written, and gives a column that was dropped
   * and added again another place in HBase. Both are only in the definition, not in the data.
   */
  private void checkValues(String options) throws Exception {
    String t = generateUniqueName(), index = generateUniqueName(), clone = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      sql.execute("CREATE TABLE " + t + " (ID INTEGER PRIMARY KEY, A INTEGER DEFAULT 7,"
          + " B VARCHAR, F.C VARCHAR DEFAULT 'c') " + options);
      sql.execute("UPSERT INTO " + t + " (ID, B) VALUES (1, 'dropped')");
      sql.execute("UPSERT INTO " + t + " VALUES (2, NULL, NULL, NULL)");
      conn.commit();
      sql.execute("ALTER TABLE " + t + " DROP COLUMN B");
      sql.execute("ALTER TABLE " + t + " ADD B INTEGER DEFAULT 5");
      sql.execute("UPSERT INTO " + t + " (ID) VALUES (3)");
      sql.execute("UPSERT INTO " + t + " (ID, A, B, F.C) VALUES (4, 1, 2, 'x')");
      conn.commit();
      sql.execute("CREATE INDEX " + index + " ON " + t + " (B) INCLUDE (A, F.C)");
      List<String> expected = Arrays.asList("1 7 5 c", "2 null 5 null", "3 7 5 c", "4 1 2 x");
      assertEquals(expected, readValues(sql, t));
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);

      // Phoenix drops the index together with its column
      sql.execute("ALTER TABLE " + t + " DROP COLUMN B");
      removeFixtureStorage(getUtility().getAdmin(), TableName.valueOf(index));
      sql.execute("ALTER TABLE " + t + " ADD B VARCHAR DEFAULT 'later'");
      sql.execute("UPSERT INTO " + t + " (ID) VALUES (5)");
      conn.commit();
      assertEquals(Collections.emptyList(), restoreAndGetWarnings(conn, request));
      assertEquals(expected, readValues(sql, t));

      CloneRequest cloneRequest = new CloneRequest();
      cloneRequest.setBackupRootDir(request.getBackupRoot().toString());
      cloneRequest.setBackupId(request.getBackupId());
      cloneRequest.setSourceTable(t);
      cloneRequest.setTargetTable(clone);
      new CloneService(conn, conf()).clone(cloneRequest);
      assertEquals(expected, readValues(sql, clone));
    }
  }

  private static ConnectionQueryServices withoutSnapshotDeletion(ConnectionQueryServices services) {
    return new DelegateConnectionQueryServices(services) {
      @Override
      public Admin getAdmin() throws SQLException {
        Admin admin = super.getAdmin();
        return (Admin) Proxy.newProxyInstance(Admin.class.getClassLoader(),
            new Class<?>[] { Admin.class }, (proxy, method, args) -> {
              if (method.getName().equals("deleteSnapshot")) {
                throw new IOException("injected");
              }
              try {
                return method.invoke(admin, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
      }
    };
  }

  private static List<String> readCatalogWithout(String table) throws Exception {
    List<String> cells = new ArrayList<>();
    try (Table catalog = getUtility().getConnection()
        .getTable(TableName.valueOf(SYSTEM_CATALOG_NAME));
        ResultScanner scanner = catalog.getScanner(new Scan().setRaw(true).readAllVersions())) {
      for (Result row : scanner) {
        if (!Bytes.toString(row.getRow()).contains(table)) {
          for (Cell cell : row.rawCells()) {
            cells.add(cell + " " + Bytes.toStringBinary(CellUtil.cloneValue(cell)));
          }
        }
      }
    }
    assertFalse(cells.isEmpty());
    return cells;
  }

  private BackupException failBeforeSwitch(PhoenixConnection conn, RestoreRequest request,
      RestoreHook hook) throws Exception {
    RestorePlan plan = plan(conn, request);
    BackupException failure = assertThrows(BackupException.class,
        () -> new RestoreService(conn, conf(), hook).restore(request, plan, operation));
    RestoreJournal journal = new JournalStore(conf(), request.getBackupRoot()).find(operation);
    assertTrue(journal.isReverted());
    assertNull(journal.getSafetyBackupId());
    return failure;
  }

  private static void split(String table) throws Exception {
    Admin admin = getUtility().getAdmin();
    byte[] region = admin.getRegions(TableName.valueOf(table)).get(0).getRegionName();
    admin.splitRegionAsync(region, PInteger.INSTANCE.toBytes(3)).get(60, TimeUnit.SECONDS);
  }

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
    return new RestoreRequest(root, manifest.getBackupId(), names[0], NewIndexPolicy.DROP);
  }
  private static String safetyBackupId(RestoreJournal journal) {
    return BackupIds.safetyBackupId(
        BackupIds.uniqueOperationId(journal.getOperationId(), journal.getToken()));
  }

  private void checkWrongLocalIndexOnlyWarns(String familyToDamage, String difference)
      throws Exception {
    String t = generateUniqueName(), clone = generateUniqueName() + "." + generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      BackupFixtures.createTable(conn, t, 10);
      sql.execute("CREATE LOCAL INDEX " + t + "_L ON " + t + " (NAME)");
      try (Table table = getUtility().getConnection().getTable(TableName.valueOf(t))) {
        BackupFixtures.deleteFamilyRows(table, familyToDamage, 2);
      }
      List<List<Object>> expected = BackupFixtures.readAll(conn, t);
      RestoreRequest request = backup(conn, StorageMode.IN_CLUSTER, t);

      checkLocalIndexWarning(conn, t, restoreAndGetWarnings(conn, request), difference);
      assertEquals(expected, BackupFixtures.readAll(conn, t));

      CloneRequest cloneRequest = new CloneRequest();
      cloneRequest.setBackupRootDir(request.getBackupRoot().toString());
      cloneRequest.setBackupId(request.getBackupId());
      cloneRequest.setSourceTable(t);
      cloneRequest.setTargetTable(clone);
      CloneResult result = new CloneService(conn, conf()).clone(cloneRequest);
      checkLocalIndexWarning(conn, clone, result.getWarnings(), difference);
      assertEquals(expected, BackupFixtures.readAll(conn, clone));
    }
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
}
