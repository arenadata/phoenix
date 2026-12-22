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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.journal.model.RollbackState;
import org.apache.phoenix.backup.journal.model.StepProgress;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class RestoreSessionTest {

  private static final String ID = "op-1";
  private static final BackupException ERROR =
    new BackupException(BackupErrorCode.PARTIAL, "T", "HBase is down", "resume");

  @Rule
  public final TemporaryFolder temporary = new TemporaryFolder();

  private JournalStore store;

  @Before
  public void setUp() throws Exception {
    store = new JournalStore(new Configuration(), new Path(temporary.getRoot().toURI()));
  }

  @Test
  public void testResumesInterruptedRestoreUntilItIsComplete() throws Exception {
    save(store.root().toString(), UserGroupInformation.getCurrentUser().getUserName());
    try (RestoreSession interrupted = RestoreSession.resume(store, ID)) {
      interrupted.beginPhase();
    }

    RestoreSession session = RestoreSession.resume(store, ID);
    session.confirmPhase();
    session.beginPhase();
    assertThrows(IllegalStateException.class, session::confirmPhase);
    session.confirmVerification(VerificationResult.nothingToVerify(Collections.emptyList()));

    assertEquals(RestoreState.COMPLETE, store.find(ID).getState());
    assertThrows(IllegalStateException.class, session::beginPhase);
    assertRefused("restore is already complete");
  }

  @Test
  public void testResumesFailedRestoreUntilItIsReverted() throws Exception {
    save(store.root().toString(), UserGroupInformation.getCurrentUser().getUserName());
    RestoreSession.resume(store, ID).fail(ERROR);
    assertFalse(store.find(ID).isReverted());
    assertTrue(store.find(ID).isRollbackRequired());

    RestoreSession.resume(store, ID).fail(ERROR, true);

    assertEquals(RestoreState.FAILED, store.find(ID).getState());
    assertTrue(store.find(ID).isReverted());
    assertRefused("restore failed and its table is as it was before");
  }

  @Test
  public void testIsNotRevertedUntilRollbackSucceeds() throws Exception {
    save(store.root().toString(), UserGroupInformation.getCurrentUser().getUserName());
    RestoreSession session = RestoreSession.resume(store, ID);

    session.beginRollback("test");
    assertNotReverted(session, "rollback is still in progress");
    session.finishRollback("HBase is down");
    assertNotReverted(session, "rollback failed");

    assertFalse(store.find(ID).isReverted());
  }

  @Test
  public void testSavesRollbackVerificationBeforeTheEnd() throws Exception {
    save(store.root().toString(), UserGroupInformation.getCurrentUser().getUserName());
    RestoreSession session = RestoreSession.resume(store, ID);
    session.beginRollback("test");
    assertThrows(IllegalStateException.class, () -> session.finishRollback(null));

    session.recordRollbackVerification(VerificationResult.nothingToVerify(Collections.emptyList()));

    RestoreJournal saved = store.find(ID);
    assertEquals(RollbackState.IN_PROGRESS, saved.getRollback());
    assertNotNull(saved.getRollbackVerification());

    // A repeated rollback must know that the table may already accept writes
    session.finishRollback("HBase is down");
    session.beginRollback("again");
    assertNotNull(store.find(ID).getRollbackVerification());
    session.finishRollback(null);
    assertEquals(RollbackState.SUCCEEDED, store.find(ID).getRollback());
  }

  @Test
  public void testRepeatsFromAnEarlierPhase() throws Exception {
    RestoreSession session = startVerification();

    session.repeatFrom(RestorePhase.SWITCH);

    RestoreJournal saved = store.find(ID);
    assertEquals(RestorePhase.SWITCH, saved.current().getPhase());
    assertEquals(StepProgress.IN_PROGRESS, saved.current().getProgress());
    assertNull(saved.current().getCompletedAt());
    assertEquals(StepProgress.PENDING, saved.getSteps().get(1).getProgress());
    assertFalse(saved.isStarted(RestorePhase.VERIFY));
    session.confirmPhase();
    assertThrows(IllegalStateException.class, () -> session.repeatFrom(RestorePhase.RELEASE));
  }

  @Test
  public void testSwitchForgetsRebuiltIndexes() throws Exception {
    RestoreSession session = startVerification();
    session.markIndexRebuilt("IDX");

    session.repeatFrom(RestorePhase.SWITCH);
    assertEquals(Collections.singleton("IDX"), store.find(ID).getRebuiltIndexes());
    session.confirmPhase();

    // The switch has put the snapshot into it again
    assertTrue(store.find(ID).getRebuiltIndexes().isEmpty());
  }

  @Test
  public void testSavesThatTheRemovalHasStarted() throws Exception {
    save(store.root().toString(), UserGroupInformation.getCurrentUser().getUserName());
    RestoreSession session = RestoreSession.resume(store, ID);
    assertFalse(store.find(ID).isPhoenixDefRemovalStarted());

    session.beginPhoenixDefRemoval(Collections.emptyMap());
    assertTrue(store.find(ID).isPhoenixDefRemovalStarted());
  }

  @Test
  public void testKeepsTheHighestCounters() throws Exception {
    save(store.root().toString(), UserGroupInformation.getCurrentUser().getUserName());
    RestoreSession session = RestoreSession.resume(store, ID);
    session.beginPhoenixDefRemoval(Collections.singletonMap("T", 4L));
    session.beginPhoenixDefRemoval(Collections.singletonMap("T", 3L));
    session.beginPhoenixDefRemoval(Collections.singletonMap("IDX", 1L));

    Map<String, Long> saved = store.find(ID).getCounters();
    assertEquals(2, saved.size());
    assertEquals(4, saved.get("T").longValue());
  }

  @Test
  public void testKeepsTheCodeOfTheFailure() throws Exception {
    RestoreSession session = startVerification();
    session.fail(ERROR, false, BackupErrorCode.VERIFICATION_FAILED);

    RestoreJournal saved = store.find(ID);
    assertEquals(BackupErrorCode.VERIFICATION_FAILED, saved.getFailureCode());
    assertEquals("PARTIAL", saved.getErrorCode());
  }

  private RestoreSession startVerification() throws Exception {
    save(store.root().toString(), UserGroupInformation.getCurrentUser().getUserName());
    RestoreSession session = RestoreSession.resume(store, ID);
    session.beginPhase();
    session.confirmPhase();
    session.beginPhase();
    return session;
  }

  @Test
  public void testStopsAfterJournalCouldNotBeSaved() throws Exception {
    save(store.root().toString(), UserGroupInformation.getCurrentUser().getUserName());
    RestoreSession session = RestoreSession.resume(store, ID);
    File directory = new File(store.path("backup-1", ID).getParent().toUri().getPath());
    assertTrue(directory.setWritable(false));
    try {
      assertThrows(IOException.class, session::beginPhase);
    } finally {
      assertTrue(directory.setWritable(true));
    }

    IllegalStateException e =
      assertThrows(IllegalStateException.class, () -> session.beginRollback("test"));

    assertEquals("journal of restore op-1 is closed", e.getMessage());
  }

  @Test
  public void testRefusesAnotherOwnerOrDirectory() throws Exception {
    save(store.root().toString(), "someone-else");
    assertRefused("only the original owner can resume a restore");
    save("/moved", UserGroupInformation.getCurrentUser().getUserName());
    assertRefused("restore journal directory changed");
  }

  private void save(String root, String owner) throws Exception {
    store.write(
      RestoreJournal.create(ID, root, owner, JournalStoreTest.journal(store.root()).getPlan()),
      false);
  }

  private static void assertNotReverted(RestoreSession session, String reason) {
    IllegalStateException e =
      assertThrows(IllegalStateException.class, () -> session.fail(ERROR, true));
    assertEquals(reason, e.getMessage());
  }

  private void assertRefused(String reason) {
    BackupException e = assertThrows(BackupException.class, () -> RestoreSession.resume(store, ID));
    assertEquals(BackupErrorCode.CONFLICT, e.getCode());
    assertEquals(reason, e.getReason());
  }
}
