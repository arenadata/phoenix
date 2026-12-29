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
package org.apache.phoenix.backup.it;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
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
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.util.ToolRunner;
import org.apache.phoenix.backup.backup.BackupRequest;
import org.apache.phoenix.backup.backup.BackupService;
import org.apache.phoenix.backup.cli.PhoenixBackupTool;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.JournalStep;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.journal.model.RestoreStepResult;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.backup.restore.planner.NewIndexPolicy;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestorePlanner;
import org.apache.phoenix.backup.restore.planner.RestoreRequest;
import org.apache.phoenix.backup.restore.planner.RestoreStep;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.backup.verify.VerifyReport;
import org.apache.phoenix.end2end.ParallelStatsDisabledIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

@Category(ParallelStatsDisabledTest.class)
public class RestoreJournalIT extends ParallelStatsDisabledIT {

  private static final ObjectMapper JSON = new ObjectMapper();

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();
  private final List<String> snapshots = new ArrayList<>();

  @After
  public void cleanup() throws Exception {
    for (String snapshot : snapshots) {
      getUtility().getAdmin().deleteSnapshot(snapshot);
    }
  }

  @Test
  public void statusShowsProgressOfUnfinishedRestore() throws Exception {
    Path root = new Path(tmp.newFolder().toURI());
    String t = generateUniqueName();
    String id = BackupIds.newOperationId();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      sql.execute("CREATE TABLE " + t + " (ID INTEGER PRIMARY KEY,V VARCHAR)");
      sql.execute("CREATE INDEX " + generateUniqueName() + " ON " + t + "(V)");
      RestoreRequest request = request(root, backup(conn, root, t), t);
      RestorePlan plan = new RestorePlanner(conn, conf()).plan(request);
      try (RestoreSession session = RestoreSession.start(conn, conf(), request, plan, id)) {
        assertEquals(RestorePhase.FENCE, begin(session).getPhase());
        session.confirm(null);
        for (String target : plan.getOfflineTables()) {
          JournalStep disable = begin(session);
          assertEquals(RestorePhase.DISABLE, disable.getPhase());
          assertEquals(target, disable.getObject());
          session.confirm(null);
        }
        assertEquals(RestorePhase.SAFETY_BACKUP, begin(session).getPhase());
        assertThrows(IllegalStateException.class, session::beginPhase);
        session.confirmSafetyBackup("safety-1", "checksum");
        begin(session);
        JsonNode result = JSON.readTree(status(root, id, "--json"));
        assertEquals(id, result.get("operationId").asText());
        assertEquals("RUNNING", result.get("state").asText());
        assertEquals(pending.getObject(), result.at("/current/object").asText());
        assertEquals("SAFETY_BACKUP", result.at("/lastCompleted/phase").asText());
        assertEquals("safety-1", result.get("safetyBackupId").asText());
        assertFalse(result.get("uncertain").asBoolean());
      }
      String text = status(root, id);
      assertTrue(text, text.contains("RUNNING") && text.contains("DROP_METADATA"));
      assertTrue(text, text.contains("if the restore process has stopped"));
    }
  }

  @Test
  public void savesTheOutcomeAndRejectStalePlan() throws Exception {
    String table = generateUniqueName();
    Path first = new Path(tmp.newFolder().toURI());
    Path second =
      new Path(getUtility().getDataTestDirOnTestFS(), "journal-" + generateUniqueName());
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      sql.execute("CREATE TABLE " + table + " (ID INTEGER PRIMARY KEY)");
      RestoreRequest a = request(first, backup(conn, first, table), table);
      RestoreRequest b = request(second, backup(conn, second, table), table);
      RestorePlanner planner = new RestorePlanner(conn, conf());
      RestorePlan planA = planner.plan(a), planB = planner.plan(b);
      String id = BackupIds.newOperationId();
      try (RestoreSession session = RestoreSession.start(conn, conf(), b, planB, id)) {
        for (RestoreStep action : planB.getActions()) {
          assertEquals(action.getObject(), begin(session).getObject());
          session.confirm(stepResult(action.getPhase(), table));
        }
      }
      RestoreJournal done = new JournalStore(conf(), second).find(id);
      assertEquals(RestoreState.COMPLETE, done.getState());
      assertNotNull(done.getVerification());
      // A checked plan goes stale between preview and admission.
      sql.execute("ALTER TABLE " + table + " ADD X INTEGER");
      assertConflict(conn, a, planA);
      RestorePlan updated = planner.plan(a);
      String failedId = BackupIds.newOperationId();
      try (RestoreSession retry = RestoreSession.start(conn, conf(), a, updated, failedId)) {
        retry.beginPhase();
        retry.fail(new BackupException(BackupErrorCode.PARTIAL, table, "injected failure",
          "phoenix-backup resume --operation " + failedId + " --root " + first));
      }
      JsonNode failure = JSON.readTree(status(first, failedId, "--json"));
      assertEquals("FAILED", failure.get("state").asText());
      assertTrue(failure.get("nextStep").asText().contains(failedId));
    }
  }

  private static JournalStep begin(RestoreSession session) throws Exception {
    session.beginPhase();
    return session.getJournal().current();
  }

  private static RestoreStepResult stepResult(RestorePhase phase, String table) {
    switch (phase) {
      case SAFETY_BACKUP:
        return RestoreStepResult.safetyBackup("safety", 0, "checksum");
      case VERIFY:
        VerifyReport report = new VerifyReport();
        report.setTable(table);
        return RestoreStepResult.verified(
          VerificationResult.passed(report, Collections.emptyList(), Collections.emptyMap()));
      default:
        return null;
    }
  }

  private static void assertConflict(PhoenixConnection conn, RestoreRequest request,
    RestorePlan plan) {
    BackupException e = assertThrows(BackupException.class, () -> {
      try (RestoreSession ignored =
        RestoreSession.start(conn, conf(), request, plan, BackupIds.newOperationId())) {
      }
    });
    assertEquals(e.getMessage(), BackupErrorCode.CONFLICT, e.getCode());
  }

  // Configuration has no cluster address: status must work without HBase
  private static String status(Path root, String id, String... flags) throws Exception {
    List<String> args =
      new ArrayList<>(Arrays.asList("status", "--root", root.toString(), "--operation", id));
    Collections.addAll(args, flags);
    ByteArrayOutputStream out = new ByteArrayOutputStream(), err = new ByteArrayOutputStream();
    int exit =
      ToolRunner.run(new Configuration(), new PhoenixBackupTool(new PrintStream(out, true, "UTF-8"),
        new PrintStream(err, true, "UTF-8")), args.toArray(new String[0]));
    assertEquals(err.toString("UTF-8"), 0, exit);
    return out.toString("UTF-8");
  }

  private String backup(PhoenixConnection conn, Path root, String... tables) throws Exception {
    BackupRequest request = new BackupRequest();
    request.setRoot(root.toString());
    request.setTables(Arrays.asList(tables));
    request.setStorage(EnumSet.of(StorageMode.IN_CLUSTER));
    Manifest manifest = new BackupService(conn, conf()).backup(request).getManifest();
    for (PhysicalTableEntry e : manifest.getPhysicalTables()) {
      snapshots.add(e.getSnapshot());
    }
    return manifest.getBackupId();
  }

  private static RestoreRequest request(Path root, String id, String table) throws BackupException {
    return new RestoreRequest(root, id, table, false, NewIndexPolicy.FAIL);
  }

  private static Configuration conf() {
    return getUtility().getConfiguration();
  }

  private static PhoenixConnection connect() throws Exception {
    return DriverManager.getConnection(getUrl()).unwrap(PhoenixConnection.class);
  }
}
