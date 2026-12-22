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
import java.util.List;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.journal.model.RollbackState;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestorePlanner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One running restore: does the work of each phase and undoes it if something fails.
 * {@link RestoreService} decides which phase is next.
 */
class RestoreExecution {

  private static final Logger LOG = LoggerFactory.getLogger(RestoreExecution.class);

  private final RestoreContext context;
  private final Admin admin;
  private final RestorePlan plan;
  private final String id;
  private final RestoreSession restoreSession;
  private final RestoreListener restoreListener;
  private final BackupReader backupReader;
  private final RestoreSnapshotManager restoreSnapshotManager;
  private final SafetyBackupManager safetyBackupManager;
  private final TableOwnerChecker tableOwnerChecker;
  private final RestoreRollback rollback;

  private TableBackup tableBackup;
  private TableBackup safetyTableBackup;
  private boolean disableTableAck = true;

  RestoreExecution(RestoreContext context, RestoreSession restoreSession,
      RestoreListener restoreListener) {
    this.context = context;
    this.admin = context.getAdmin();
    this.plan = context.getPlan();
    this.id = context.getOperationId();
    this.restoreSession = restoreSession;
    this.restoreListener = restoreListener;
    this.backupReader = new BackupReader(context);
    this.restoreSnapshotManager = new RestoreSnapshotManager(context);
    this.safetyBackupManager = new SafetyBackupManager(context);
    this.tableOwnerChecker = new TableOwnerChecker(context, restoreSession);
    this.rollback = new RestoreRollback(context, restoreSession, tableOwnerChecker);
  }

  /** The backup directory can be shared by clusters, and resume can be started on another one */
  void checkCluster() throws IOException, BackupException {
    if (!BackupCompatibility.isSameCluster(plan.getClusterId(),
        BackupCompatibility.clusterId(admin))) {
      throw BackupException.conflictError(plan.getTable(), "restore belongs to another cluster",
          "run it on cluster " + plan.getClusterId());
    }
  }

  /** Only to go on with the restore. A rollback or a release must work without the backup */
  void readBackup() throws IOException, BackupException {
    tableBackup = backupReader.read();
  }

  /**
   * Checks that an interrupted restore can go on. An unfinished switch or check starts again from
   * the switch. Changes only the journal, nothing in the cluster.
   */
  void prepareToContinue() throws BackupException {
    RestorePhase phase = restoreSession.getJournal().current().getPhase();
    try {
      readBackup();
      switch (phase) {
        case PREPARE:
          RestorePlan current = new RestorePlanner(context.getConnection(), context.getConf())
            .plan(context.getRequest());
          if (!current.equals(plan)) {
            throw BackupException.conflictError(plan.getTable(), "initial plan changed",
              "check restore status");
          }
          break;
        case SAFETY_BACKUP:
          tableOwnerChecker.checkUnchanged();
          break;
        case SWITCH:
        case VERIFY:
          try {
            loadSafety();
          } catch (IOException | BackupException e) {
            if (phase != RestorePhase.VERIFY || !canOnlyVerify()) {
              throw e;
            }
            LOG.warn("Restore {}: cannot read the safety backup, only checking the restored table",
                id, e);
            break;
          }
          // The table may be half changed, so switch again
          tableOwnerChecker.checkCanBeReplaced(safetyTableBackup);
          restoreSession.repeatFrom(RestorePhase.SWITCH);
          break;
        default:
          throw new IllegalStateException("nothing to check before " + phase);
      }
    } catch (BackupException e) {
      throw resumeError(e.getCode(), e.getObjectName(), e.getReason(), e.getNextStep(), e);
    } catch (IOException | SQLException e) {
      throw resumeError(BackupErrorCode.INTERNAL, plan.getTable(),
          "cannot continue restore " + id + ": " + e.getMessage(), "fix the cause", e);
    }
  }

  /**
   * The restored table is complete and waits for its verification, which needs no safety backup. An
   * index whose rebuild has begun may be incomplete, and only a new switch puts it right.
   */
  private boolean canOnlyVerify() throws IOException, SQLException, BackupException {
    return restoreSession.getJournal().getRebuiltIndexes().isEmpty()
        && tableOwnerChecker.checkCanBeReplaced(null) != null;
  }

  /** @param isRepeated an earlier process has started this phase, but didn't finish it */
  void run(RestorePhase phase, boolean isRepeated) throws BackupException {
    JournalUpdate result;
    try {
      restoreListener.beforePhase(phase);
      result = apply(phase, isRepeated);
    } catch (Throwable t) {
      throw handlePhaseFailure(phase, t);
    }
    // Not in the try/catch, the phase succeeded, so a journal that can't be saved must not undo it
    saveProgress(result);
  }

  private JournalUpdate apply(RestorePhase phase, boolean isRepeated)
    throws IOException, SQLException, BackupException {
    switch (phase) {
      case PREPARE:
        prepare();
        return restoreSession::confirmPhase;
      case SAFETY_BACKUP:
        takeSafetyBackup(isRepeated);
        String checksum = RestorePlanner.manifestChecksum(safetyTableBackup.getManifest());
        return () -> restoreSession.confirmSafetyBackup(safetyTableBackup.getId(), checksum);
      case SWITCH:
        switchTable();
        return restoreSession::confirmPhase;
      case VERIFY:
        VerificationResult result = verify();
        return () -> restoreSession.confirmVerification(result);
      case RELEASE:
        release();
        return restoreSession::confirmPhase;
      default:
        throw new IllegalStateException("unknown phase " + phase);
    }
  }

  private void prepare() throws IOException, BackupException {
    Manifest manifest = tableBackup.getManifest();
    for (String table : plan.getImports()) {
      restoreSnapshotManager.importSnapshot(manifest, table);
    }
    for (String table : plan.getSnapshots().keySet()) {
      context.getSnapshotComparator()
          .checkReadAccess(restoreSnapshotManager.verifySnapshot(manifest, table));
    }
    tableOwnerChecker.checkOnline();
  }

  private void takeSafetyBackup(boolean isRepeated)
    throws IOException, SQLException, BackupException {
    tableOwnerChecker.checkUnchanged();
    if (isRepeated) {
      safetyBackupManager.discardUnconfirmed();
    }
    restoreSnapshotManager.verifySnapshots(tableBackup.getManifest());
    // data table goes first: without it, clients can't write to the indexes either
    String base = context.getHBaseTable();
    takeOffline(base);
    for (String name : plan.getOfflineTables()) {
      if (!name.equals(base)) {
        takeOffline(name);
      }
    }
    safetyTableBackup = safetyBackupManager.create();
  }

  private void takeOffline(String name) throws IOException, BackupException {
    tableOwnerChecker.checkHBaseUnchanged(name);
    TableName table = TableName.valueOf(name);
    if (admin.isTableDisabled(table)) {
      return;
    }
    try {
      admin.disableTable(table);
    } catch (IOException e) {
      // false if HBase didn't confirm disable request for table, because of a timeout
      // HBase may still finish such request later
      disableTableAck = false;
      throw e;
    }
    try {
      // HBase may have split region just before the table offline
      tableOwnerChecker.checkHBaseUnchanged(name);
    } catch (BackupException e) {
      admin.enableTable(table);
      throw e;
    }
  }

  private void loadSafety() throws IOException, BackupException {
    RestoreJournal journal = restoreSession.getJournal();
    if (journal.getSafetyBackupId() == null) {
      return;
    }
    TableBackup loaded;
    try {
      loaded = safetyBackupManager.load();
    } catch (BackupException e) {
      throw new BackupException(e.getCode(), e.getObjectName(), e.getReason(),
          "bring the safety backup back. If it's lost, remove " + plan.getTable()
              + " from Phoenix and HBase, and start a new restore instead", e);
    }
    String checksum = RestorePlanner.manifestChecksum(loaded.getManifest());
    if (!checksum.equals(journal.getSafetyChecksum())) {
      throw BackupException.conflictError(loaded.getId(), "safety backup changed",
        "check who changed it");
    }
    safetyTableBackup = loaded;
  }

  private void switchTable() throws IOException, SQLException, BackupException {
    restoreSnapshotManager.verifySnapshots(tableBackup.getManifest());
    new TableSwitcher(context, restoreSession, tableOwnerChecker,
        restoreListener::beforeSwitch).switchTo(tableBackup, safetyTableBackup);
  }

  private VerificationResult verify() throws IOException, SQLException, BackupException {
    return new RestoredTableVerifier(context, restoreSession, tableOwnerChecker, tableBackup,
      safetyTableBackup).verify();
  }

  private void release() throws IOException, BackupException {
    for (String name : plan.getHBaseStates().keySet()) {
      // Otherwise this restore would report success for the data of the other one
      tableOwnerChecker.checkNoOtherRestore(TableName.valueOf(name));
    }
    // The table goes first: it must not stay read-only because snapshot can't be deleted
    context.getTableLock().unlockTables(plan.getHBaseStates().keySet(), context.getHBaseTable());
    restoreSnapshotManager.deleteImports();
  }

  /** Brings the original table back: turns it on again, or rolls it back if it was changed */
  private void undoRestore(String reason) throws IOException, SQLException, BackupException {
    RestoreJournal journal = restoreSession.getJournal();
    if (!journal.isStarted(RestorePhase.SWITCH) || !rollback.isTableSwitchNeeded()) {
      boolean hasUnfinishedRollback =
          journal.getRollback() != null && journal.getRollback() != RollbackState.SUCCEEDED;
      if (hasUnfinishedRollback) {
        // The journal must say that this one has succeeded, or the restore can't be closed
        rollBack(reason, () -> reopenAndRecord(Collections.emptyList()));
      } else {
        rollback.reopen();
      }
    } else if (journal.getRollback() != RollbackState.SUCCEEDED) {
      rollBack(reason, this::switchBack);
    }
    deleteImports();
  }

  /** The table is already back, so a snapshot that can't be deleted is no reason to fail */
  private void deleteImports() {
    try {
      restoreSnapshotManager.deleteImports();
    } catch (IOException e) {
      LOG.warn("Restore {} left imported snapshots behind", id, e);
    }
  }

  /** The original table is still in place */
  private void reopenAndRecord(List<String> warnings)
      throws IOException, SQLException, BackupException {
    rollback.reopen();
    if (restoreSession.getJournal().getRollbackVerification() == null) {
      restoreSession.recordRollbackVerification(VerificationResult.nothingToVerify(warnings));
    }
  }

  private void switchBack() throws IOException, SQLException, BackupException {
    if (safetyTableBackup == null
        && restoreSession.getJournal().getRollbackVerification() == null) {
      try {
        loadSafety();
      } catch (IOException | BackupException e) {
        if (!tableOwnerChecker.isUntouched()) {
          throw e;
        }
        LOG.warn("Restore {}: cannot read the safety backup, only turning {} on", id,
            plan.getTable(), e);
        reopenAndRecord(Collections.singletonList(
            "the safety backup can't be read, so the unchanged table " + plan.getTable()
                + " was only turned on. Phoenix may still finish an old request to"
                + " remove its definition. Check in a few minutes that the table is there"));
        return;
      }
    }
    rollback.run(safetyTableBackup);
  }

  private void rollBack(String reason, RollbackAction action)
      throws IOException, SQLException, BackupException {
    restoreSession.beginRollback(reason);
    try {
      action.run();
    } catch (Throwable failure) {
      saveFailure(failure, () -> restoreSession.finishRollback(failure.toString()));
      throw failure;
    }
    restoreSession.finishRollback(null);
  }

  /** Undoes a restore that an earlier process left interrupted or failed */
  void rollBackOnResume() throws IOException, BackupException {
    try {
      undoRestore("rolled back on request");
    } catch (Throwable t) {
      BackupException error = new BackupException(BackupErrorCode.PARTIAL, plan.getTable(),
          "rollback of restore " + id + " failed: " + BackupException.messageOf(t),
        nextStepForRollbackError(t), t);
      saveFailure(error, () -> restoreSession.fail(error));
      throw error;
    }
    restoreSession.finishReverted("rolled back on request");
  }

  /** If the failure can't be saved, the caller still gets the failure, with that error added */
  private static void saveFailure(Throwable failure, JournalUpdate update) {
    try {
      update.save();
    } catch (IOException | BackupException | RuntimeException e) {
      failure.addSuppressed(e);
    }
  }

  /** Tells the user what to do if the rollback failed */
  private String nextStepForRollbackError(Throwable failure) {
    String advice = failure instanceof BackupException
      ? ((BackupException) failure).getNextStep()
      : "fix the cause";
    return "keep target clients paused. " + advice + ". Then run "
      + restoreSession.getJournal().resumeCommand() + ", it repeats the rollback";
  }

  /** Without its journal the restore must stop. Resume finds out what was really done. */
  void saveProgress(JournalUpdate update) throws BackupException {
    try {
      update.save();
    } catch (IOException | BackupException e) {
      throw new BackupException(BackupErrorCode.PARTIAL, plan.getTable(),
        "cannot save the progress of restore " + id + ": " + e, nextStepForJournalError(), e);
    }
  }

  /** Tells the user what to do if the journal can't be saved */
  private String nextStepForJournalError() {
    RestoreJournal journal = restoreSession.getJournal();
    return "keep target clients paused. Fix access to " + journal.getRoot() + ", then run "
      + journal.resumeCommand();
  }

  private BackupException resumeError(BackupErrorCode code, String object, String reason,
      String nextStep, Exception cause) {
    return new BackupException(code, object, reason,
        "keep target clients paused. " + nextStep + ". Then run " + restoreSession.getJournal()
            .resumeCommand() + ". Add --rollback to put the original table back instead", cause);
  }

  /**
   * Undoes the restore after a phase failed, and saves the failure in the journal. A failed release
   * phase is not undone, because the restored table is already verified.
   * @return the exception to throw
   */
  private BackupException handlePhaseFailure(RestorePhase phase, Throwable cause) {
    if (phase == RestorePhase.RELEASE) {
      // The restored table is verified and stays. Resume only repeats this phase
      return new BackupException(BackupErrorCode.PARTIAL, plan.getTable(),
          "verified restore " + id + " has pending cleanup: " + BackupException.messageOf(cause),
        "run " + restoreSession.getJournal().resumeCommand() + " to finish cleanup", cause);
    }
    BackupErrorCode code = cause instanceof BackupException
      ? ((BackupException) cause).getCode()
      : BackupErrorCode.INTERNAL;
    boolean reverted = false;
    String cleanupFailure = "";
    String nextStep = "check status and repeat planning";
    try {
      undoRestore(cause.toString());
      // HBase may still finish a request to disable the table. The restore stays unfinished until
      // a later resume sees the final state
      reverted = disableTableAck;
      if (!reverted) {
        cleanupFailure = ". The table is online, but the failed request may still run in HBase";
        nextStep = "run " + restoreSession.getJournal().resumeCommand() + " to check the table";
      }
    } catch (Throwable t) {
      cause.addSuppressed(t);
      cleanupFailure = ". Recovery failed: " + BackupException.messageOf(t);
      nextStep = nextStepForRollbackError(t);
    }
    BackupException error =
        new BackupException(reverted ? code : BackupErrorCode.PARTIAL, plan.getTable(),
            "restore " + id + " failed during " + phase + " (" + code + "): "
                + BackupException.messageOf(cause) + cleanupFailure,
      nextStep, cause);
    try {
      restoreSession.fail(error, reverted, code);
    } catch (Exception journal) {
      error.addSuppressed(journal);
      return new BackupException(BackupErrorCode.PARTIAL, plan.getTable(),
        error.getReason() + ". Could not persist failure: " + journal.getMessage(),
        nextStepForJournalError(), error);
    }
    return error;
  }
  private interface RollbackAction {
    void run() throws IOException, SQLException, BackupException;
  }
  interface JournalUpdate {
    void save() throws IOException, BackupException;
  }
}
