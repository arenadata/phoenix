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
package org.apache.phoenix.backup.journal;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Collections;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.journal.model.RollbackState;
import org.apache.phoenix.backup.journal.model.StepProgress;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class JournalStoreTest {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String PLAN = "{'backupId':'backup-1','table':'T','clusterId':'cluster',"
    + "'manifestChecksum':'M','newIndexPolicy':'FAIL',"
    + "'actions':[{'phase':'SWITCH'},{'phase':'VERIFY'}],'snapshots':{'T':'S'},'imports':[],"
    + "'differences':[],'postBackupIndexes':['NEW'],'conflicts':[],'localIndexSequencePresent':false,'offlineTables':['T'],'phoenixStates':{'T':{'present':true}},"
    + "'hbaseStates':{}}";

  @Rule
  public TemporaryFolder temporary = new TemporaryFolder();

  static RestoreJournal journal(Path root) throws IOException {
    RestorePlan plan = JSON.readValue(PLAN.replace('\'', '"'), RestorePlan.class);
    return RestoreJournal.create("op-1", root.toString(), "worker", plan);
  }

  @Test
  public void failedPublicationPreservesPreviousImage() throws Exception {
    Path root = new Path(temporary.getRoot().toURI());
    JournalStore store = new JournalStore(new Configuration(), root);
    RestoreJournal j = journal(root);
    store.write(j, true);
    java.nio.file.Path target = Paths.get(store.path(j.getBackupId(), j.getOperationId()).toUri());
    Files.write(target.resolveSibling(".op-1.json.unfinished"), new byte[] { '{' });
    assertThrows(IOException.class,
      () -> JournalStore.publishLocal(target.resolveSibling("missing-temp"), target, false));
    j.getSteps().get(0).begin();
    assertThrows(IOException.class, () -> store.write(j, true));
    assertEquals(StepProgress.PENDING, store.find(j.getOperationId()).current().getProgress());
    assertEquals(BackupErrorCode.CONFLICT,
      assertThrows(BackupException.class, () -> store.requireUnused(j.getOperationId())).getCode());
    store.write(j, false);
    assertEquals(StepProgress.IN_PROGRESS, store.find(j.getOperationId()).current().getProgress());
  }

  @Test
  public void validatesStoredIdentityAndFormat() throws Exception {
    Path root = new Path(temporary.getRoot().toURI());
    JournalStore store = new JournalStore(new Configuration(), root);
    RestoreJournal j = journal(root);
    store.write(j, true);
    java.nio.file.Path target = Paths.get(store.path(j.getBackupId(), j.getOperationId()).toUri());
    ObjectNode doc = JSON.valueToTree(j);
    doc.put("extension", true);
    Files.write(target, JSON.writeValueAsBytes(doc));
    assertEquals(j.getTable(), store.find(j.getOperationId()).getTable());
    doc.put("operationId", "another");
    Files.write(target, JSON.writeValueAsBytes(doc));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT,
      assertThrows(BackupException.class, () -> store.find(j.getOperationId())).getCode());
    Files.write(target, new byte[] { '{' });
    assertEquals(BackupErrorCode.BACKUP_CORRUPT,
      assertThrows(BackupException.class, () -> store.find(j.getOperationId())).getCode());
    assertEquals(BackupErrorCode.USAGE,
      assertThrows(BackupException.class, () -> store.find("../bad")).getCode());
  }

  @Test
  public void keepsSafetyBackupAndTheRollbackOutcome() throws Exception {
    Path root = new Path(temporary.getRoot().toURI());
    JournalStore store = new JournalStore(new Configuration(), root);
    RestoreJournal j = journal(root);
    j.getSteps().get(0).begin();
    j.recordSafetyBackup("safety-1", "checksum");
    j.getSteps().get(0).complete();
    j.getSteps().get(1).begin();
    j.recordRebuild("IDX");
    assertFalse(j.isRollbackRequired());
    j.recordRollback(RollbackState.FAILED, "HBase is down");
    j.setState(RestoreState.FAILED);
    store.write(j, true);

    RestoreJournal saved = store.find("op-1");
    assertEquals(j.getPlan(), saved.getPlan());
    assertEquals("safety-1", saved.getSafetyBackupId());
    assertEquals("checksum", saved.getSafetyChecksum());
    assertEquals(StepProgress.DONE, saved.getSteps().get(0).getProgress());
    assertEquals(StepProgress.IN_PROGRESS, saved.getSteps().get(1).getProgress());
    assertEquals(Collections.singleton("IDX"), saved.getRebuiltIndexes());
    assertEquals("HBase is down", saved.getRollbackError());
    assertTrue(saved.isRollbackRequired());
    assertTrue(saved.isStarted(RestorePhase.VERIFY));
    assertFalse(saved.isStarted(RestorePhase.RELEASE));
    saved.setReverted(true);
    assertFalse(saved.isRollbackRequired());
  }

  @Test
  public void refusesStorageWithoutAtomicReplacement() throws Exception {
    Configuration conf = new Configuration();
    conf.setClass("fs.s3a.impl", FakeS3.class, FileSystem.class);
    Path root = new Path("s3a:///backups");
    JournalStore store = new JournalStore(conf, root);
    RestoreJournal j = journal(root);

    BackupException e = assertThrows(BackupException.class, () -> store.write(j, true));

    assertEquals(BackupErrorCode.PRECONDITION_FAILED, e.getCode());
    assertEquals("s3a:/backups", e.getObjectName());
    assertEquals("restore can't keep its journal on s3a", e.getReason());
    assertEquals("copy the backup to HDFS and restore it from there", e.getNextStep());
  }

  public static class FakeS3 extends RawLocalFileSystem {

    @Override
    public URI getUri() {
      return URI.create("s3a:///");
    }
  }
}
