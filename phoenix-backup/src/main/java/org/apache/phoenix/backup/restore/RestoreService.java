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
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.JournalStep;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.journal.model.StepProgress;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestoreRequest;
import org.apache.phoenix.jdbc.PhoenixConnection;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

/**
 * Restores a table in place: runs the phases of a {@link RestorePlan} in order and records each one
 * in the restore journal. If a phase fails, the original table is put back. If the process dies,
 * {@link #resume(Path, String, boolean)} finishes the restore or rolls it back.
 * @see RestoreExecution
 */
public class RestoreService {

  private final PhoenixConnection connection;
  private final Configuration conf;
  private final RestoreListener listener;

  public RestoreService(PhoenixConnection connection, Configuration conf) {
    this(connection, conf, RestoreListener.NOOP);
  }

  @VisibleForTesting
  public RestoreService(PhoenixConnection connection, Configuration conf,
    RestoreListener listener) {
    this.connection = connection;
    this.conf = conf;
    this.listener = listener;
  }

  public RestoreJournal restore(RestoreRequest request, RestorePlan plan, String operationId)
    throws IOException, SQLException, BackupException {
    try (Admin admin = connection.getQueryServices().getAdmin();
      RestoreSession session = RestoreSession.start(connection, conf, request, plan, operationId)) {
      RestoreExecution execution = new RestoreExecution(
          new RestoreContext(connection, conf, admin, request, plan, operationId, session.token()),
          session, listener);
      try {
        execution.readBackup();
      } catch (IOException | BackupException | RuntimeException failure) {
        // Nothing has started yet, so the table is as it was before
        session.fail(prepareError(plan.getTable(), failure), true);
        throw failure;
      }
      execute(execution, session);
      return session.getJournal();
    }
  }

  @VisibleForTesting
  public RestoreJournal resume(Path root, String id)
      throws IOException, SQLException, BackupException {
    return resume(root, id, false);
  }

  /**
   * Finishes an operation that another worker left. An interrupted restore continues, a failed one
   * is rolled back again.
   * @param undo roll back an interrupted restore too, instead of continuing it
   */
  public RestoreJournal resume(Path root, String id, boolean undo)
    throws IOException, SQLException, BackupException {
    JournalStore journalStore = new JournalStore(conf, root);
    try (Admin admin = connection.getQueryServices().getAdmin();
      RestoreSession session = RestoreSession.resume(journalStore, id)) {
      RestoreJournal restoreJournal = session.getJournal();
      RestorePlan restorePlan = restoreJournal.getPlan();
      RestoreContext context = new RestoreContext(connection, conf, admin,
        RestoreRequest.of(root, restorePlan), restorePlan, id, session.token());
      RestoreExecution execution = new RestoreExecution(context, session, listener);
      execution.checkCluster();
      boolean isRollback = undo || restoreJournal.isRollbackRequired();
      boolean isVerified = restoreJournal.getVerification() != null;
      if (isRollback && isVerified) {
        throw new BackupException(BackupErrorCode.CONFLICT, id,
          "the restored table is already verified, only its cleanup is left",
          "run " + restoreJournal.resumeCommand());
      }
      if (isRollback) {
        execution.rollBackOnResume();
        return restoreJournal;
      }
      if (!isVerified) {
        execution.prepareToContinue();
      }
      execute(execution, session);
      return restoreJournal;
    }
  }

  /**
   * Runs the unfinished phases. The journal is saved before and after each one, so that resume
   * knows where a killed restore stopped.
   */
  private void execute(RestoreExecution execution, RestoreSession session) throws BackupException {
    RestoreJournal restoreJournal = session.getJournal();
    while (restoreJournal.current() != null) {
      JournalStep step = restoreJournal.current();
      boolean isRepeated = step.getProgress() == StepProgress.IN_PROGRESS;
      if (!isRepeated) {
        execution.saveProgress(session::beginPhase);
      }
      execution.run(step.getPhase(), isRepeated);
    }
  }

  private static BackupException prepareError(String table, Exception failure) {
    if (failure instanceof BackupException) {
      return (BackupException) failure;
    }
    return new BackupException(BackupErrorCode.INTERNAL, table,
        "cannot prepare the restore: " + failure.getMessage(), "fix the cause and repeat", failure);
  }
}
