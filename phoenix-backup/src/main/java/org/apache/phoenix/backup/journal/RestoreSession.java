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

import java.io.IOException;
import java.sql.SQLException;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.journal.model.RollbackState;
import org.apache.phoenix.backup.journal.model.StepProgress;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestorePlanner;
import org.apache.phoenix.backup.restore.planner.RestoreRequest;
import org.apache.phoenix.jdbc.PhoenixConnection;

import org.apache.phoenix.thirdparty.com.google.common.base.Preconditions;

/**
 * Work of one process on one restore. It saves the journal before and after each phase. Nothing
 * stops another process from working on the same table or resuming the same restore.
 */
public class RestoreSession implements AutoCloseable {

  private final RestoreJournal journal;
  private final JournalStore store;

  private boolean closed;

  private RestoreSession(RestoreJournal journal, JournalStore store) {
    this.journal = journal;
    this.store = store;
  }

  public static RestoreSession start(PhoenixConnection connection, Configuration conf,
    RestoreRequest request, RestorePlan plan, String operationId)
    throws IOException, SQLException, BackupException {
    if (plan.hasConflicts() || !plan.hasActions()) {
      throw BackupException.conflictError(plan.getTable(), "plan has unresolved conflicts",
        "resolve conflicts and repeat the dry run");
    }
    JournalStore store = new JournalStore(conf, request.getBackupRoot());
    RestoreJournal restoreJournal = RestoreJournal.create(operationId, store.root().toString(),
      UserGroupInformation.getCurrentUser().getUserName(), plan);
    store.requireUnused(operationId);
    RestorePlan currentPlan = new RestorePlanner(connection, conf).plan(request);
    if (!plan.equals(currentPlan)) {
      throw BackupException.conflictError(plan.getTable(),
        "backup or destination changed after planning", "repeat the dry run");
    }
    store.write(restoreJournal, true);
    return new RestoreSession(restoreJournal, store);
  }

  public static RestoreSession resume(JournalStore store, String operationId)
    throws IOException, BackupException {
    RestoreJournal journal = store.find(operationId);
    checkCanResume(journal, store);
    return new RestoreSession(journal, store);
  }

  private static void checkCanResume(RestoreJournal journal, JournalStore store)
    throws IOException, BackupException {
    String id = journal.getOperationId();
    if (journal.isReverted()) {
      throw BackupException.conflictError(id, "restore failed and its table is as it was before",
        "repeat the dry run, then restore again");
    }
    if (journal.isFinished()) {
      throw BackupException.conflictError(id, "restore is already complete",
        "nothing is left to resume");
    }
    if (!store.root().toString().equals(journal.getRoot())) {
      throw BackupException.conflictError(id, "restore journal directory changed",
        "use the original backup root " + journal.getRoot());
    }
    if (!UserGroupInformation.getCurrentUser().getUserName().equals(journal.getOwner())) {
      throw BackupException.conflictError(id, "only the original owner can resume a restore",
        "run " + journal.resumeCommand() + " as " + journal.getOwner());
    }
  }

  public RestoreJournal getJournal() {
    return journal;
  }

  public void markIndexRebuilt(String hbaseTable) throws IOException, BackupException {
    requireCurrent(RestorePhase.VERIFY);
    journal.recordRebuild(hbaseTable);
    save();
  }

  public void beginPhoenixDefRemoval(Map<String, Long> counters)
    throws IOException, BackupException {
    requireUnfinished();
    journal.recordPhoenixDefRemoval(counters);
    save();
  }

  /** Saves that the current phase has started. It must be pending, so a phase can't start twice */
  public void beginPhase() throws IOException, BackupException {
    require(StepProgress.PENDING).begin();
    save();
  }

  /**
   * Starts this phase again, and with it the later ones. A killed process could have stopped
   * anywhere in them.
   */
  public void repeatFrom(RestorePhase phase) throws IOException, BackupException {
    requireUnfinished();
    JournalStep repeated = journal.getSteps().stream().filter(step -> step.getPhase() == phase)
      .findFirst().orElseThrow(() -> new IllegalStateException("no " + phase + " in the plan"));
    int first = journal.getSteps().indexOf(repeated);
    int current = journal.getSteps().indexOf(journal.current());
    Preconditions.checkState(first <= current, "%s has not been reached", phase);
    journal.getSteps().subList(first, journal.getSteps().size()).forEach(JournalStep::reset);
    repeated.begin();
    save();
  }

  /** Finishes a phase that has nothing to record */
  public void confirmPhase() throws IOException, BackupException {
    RestorePhase phase = require(StepProgress.IN_PROGRESS).getPhase();
    Preconditions.checkState(phase != RestorePhase.SAFETY_BACKUP && phase != RestorePhase.VERIFY,
      "%s must record its result", phase);
    if (phase == RestorePhase.SWITCH) {
      journal.clearRebuiltIndexes();
    }
    completeCurrent();
  }

  public void confirmSafetyBackup(String id, String manifestChecksum)
    throws IOException, BackupException {
    requireCurrent(RestorePhase.SAFETY_BACKUP);
    journal.recordSafetyBackup(id, manifestChecksum);
    completeCurrent();
  }

  public void confirmVerification(VerificationResult result) throws IOException, BackupException {
    requireCurrent(RestorePhase.VERIFY);
    journal.recordVerification(result);
    completeCurrent();
  }

  private void requireCurrent(RestorePhase expected) {
    RestorePhase phase = require(StepProgress.IN_PROGRESS).getPhase();
    Preconditions.checkState(phase == expected, "expected %s, but it is %s", expected, phase);
  }

  private void completeCurrent() throws IOException, BackupException {
    journal.current().complete();
    if (journal.current() == null) {
      journal.setState(RestoreState.COMPLETE);
    }
    save();
  }

  public void beginRollback(String reason) throws IOException, BackupException {
    requireUnfinished();
    journal.setState(RestoreState.RUNNING);
    journal.recordRollback(RollbackState.IN_PROGRESS, null);
    journal.recordReason(reason);
    save();
  }

  /** Must be saved before the tables accept writes, see {@link RestoreJournal} */
  public void recordRollbackVerification(VerificationResult result)
    throws IOException, BackupException {
    requireUnfinished();
    Preconditions.checkState(journal.getRollback() == RollbackState.IN_PROGRESS,
      "rollback is not in progress");
    journal.recordRollbackVerification(result);
    save();
  }

  /** @param failure null if the original table is back */
  public void finishRollback(@Nullable String failure) throws IOException, BackupException {
    requireUnfinished();
    Preconditions.checkState(journal.getRollback() == RollbackState.IN_PROGRESS,
      "rollback is not in progress");
    Preconditions.checkState(failure != null || journal.getRollbackVerification() != null,
      "rollback is not verified");
    journal.recordRollback(failure == null ? RollbackState.SUCCEEDED : RollbackState.FAILED,
      failure);
    save();
  }

  public void fail(BackupException error) throws IOException, BackupException {
    fail(error, false);
  }

  public void fail(BackupException error, boolean reverted) throws IOException, BackupException {
    journal.recordError(error);
    finishFailed(reverted);
  }

  public void fail(BackupException error, boolean reverted, BackupErrorCode cause)
    throws IOException, BackupException {
    journal.recordFailureCode(cause);
    fail(error, reverted);
  }

  public void finishReverted(String reason) throws IOException, BackupException {
    journal.recordReason(reason);
    journal.recordNextStep("repeat the dry run, then restore again");
    finishFailed(true);
  }

  private void finishFailed(boolean reverted) throws IOException, BackupException {
    requireUnfinished();
    if (reverted) {
      Preconditions.checkState(journal.getRollback() != RollbackState.IN_PROGRESS,
        "rollback is still in progress");
      Preconditions.checkState(journal.getRollback() != RollbackState.FAILED, "rollback failed");
    }
    journal.setState(RestoreState.FAILED);
    journal.setReverted(reverted);
    save();
    close();
  }

  public String token() {
    return journal.getToken();
  }

  private void save() throws IOException, BackupException {
    journal.touch();
    try {
      store.write(journal, false);
    } catch (IOException | BackupException | RuntimeException e) {
      close();
      throw e;
    }
  }

  private void requireUnfinished() {
    Preconditions.checkState(!journal.isFinished(), "restore %s is finished",
      journal.getOperationId());
    // failed write closes it: the next steps can't be saved either
    Preconditions.checkState(!closed, "journal of restore %s is closed", journal.getOperationId());
  }

  private JournalStep require(StepProgress progress) {
    requireUnfinished();
    JournalStep step = journal.current();
    Preconditions.checkState(
      journal.getState() == RestoreState.RUNNING && step.getProgress() == progress,
      "no %s action for %s", progress, journal.getOperationId());
    return step;
  }

  @Override
  public void close() {
    closed = true;
  }
}
