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
package org.apache.phoenix.backup.cli;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.journal.JournalStep;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.restore.planner.RestorePhase;

import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;

class StatusCommand extends BaseCommand {
  @Override
  String name() {
    return "status";
  }

  @Override
  String description() {
    return "Show the progress of a journaled in-place restore";
  }

  @Override
  Options options() {
    return new Options().addOption(required("operation", "id", "restore operation ID"))
      .addOption(rootOption("backup directory containing the restore journal"));
  }

  @Override
  int execute(CommandLine cmd, Configuration conf, Output out) throws Exception {
    JournalStore store = new JournalStore(conf, new Path(root(cmd, conf)));
    RestoreJournal journal = store.find(cmd.getOptionValue("operation"));
    JournalStep current = journal.current();
    Map<String, Object> fields = new LinkedHashMap<>();
    boolean rollbackRequired = journal.isRollbackRequired();
    boolean cleanupPending = current != null && current.getPhase() == RestorePhase.RELEASE
      && journal.getVerification() != null;
    fields.put("cleanupPending", cleanupPending);
    fields.put("state", journal.getState());
    fields.put("owner", journal.getOwner());
    fields.put("table", journal.getTable());
    fields.put("backupId", journal.getBackupId());
    fields.put("createdAt", journal.getCreatedAt());
    fields.put("updatedAt", journal.getUpdatedAt());
    fields.put("current", current);
    fields.put("rollbackRequired", rollbackRequired);
    fields.put("lastCompleted", journal.lastCompleted());
    fields.put("steps", journal.getSteps());
    fields.put("previouslyAbsent", journal.isPreviouslyAbsent());
    fields.put("safetyBackupId", journal.getSafetyBackupId());
    fields.put("verification", journal.getVerification());
    fields.put("rollback", journal.getRollback());
    fields.put("rollbackVerification", journal.getRollbackVerification());
    fields.put("rollbackError", journal.getRollbackError());
    fields.put("failureCode", journal.getErrorCode());
    fields.put("failure", journal.getError());
    String nextStep = journal.getNextStep();
    if (journal.getState() == RestoreState.RUNNING) {
      String purpose =
        " to continue the restore. Add --rollback to put the original table back instead";
      if (rollbackRequired) {
        purpose = " to finish the rollback";
      } else if (cleanupPending) {
        purpose = " to finish the release";
      }
      nextStep = "if the restore process has stopped, run " + journal.resumeCommand() + purpose;
    }
    fields.put("nextStep", nextStep);

    StringBuilder text = new StringBuilder("Restore ").append(journal.getOperationId())
      .append(" of ").append(journal.getTable()).append(" from ").append(journal.getBackupId())
      .append(" — ").append(journal.getState()).append("\nOwner: ").append(journal.getOwner())
      .append("\nUpdated: ").append(journal.getUpdatedAt());
    if (cleanupPending) {
      text.append("\nCleanup pending. Resume this operation if interrupted.");
    }
    if (current != null) {
      text.append("\nCurrent: ").append(current.getPhase());
      if (rollbackRequired) {
        text.append(" (rollback required)");
      }
    }
    JournalStep last = journal.lastCompleted();
    if (last != null) {
      text.append("\nLast completed: ").append(last.getPhase());
    }
    if (journal.getSafetyBackupId() != null) {
      text.append("\nSafety backup: ").append(journal.getSafetyBackupId());
    }
    if (journal.isPreviouslyAbsent()) {
      text.append("\nTable was absent before restore");
    }
    for (JournalStep step : journal.getSteps()) {
      text.append("\n  ").append(step.getProgress()).append(" ").append(step.getPhase());
    }
    if (journal.getRollback() != null) {
      text.append("\nRollback: ").append(journal.getRollback());
    }
    Stream.of(journal.getVerification(), journal.getRollbackVerification()).filter(Objects::nonNull)
      .flatMap(result -> result.getWarnings().stream())
      .forEach(warning -> text.append("\nWarning: ").append(warning));
    if (journal.getError() != null) {
      text.append("\n").append(journal.getError());
    }
    if (nextStep != null) {
      text.append("\nNext step: ").append(nextStep);
    }
    out.result(fields, text.toString());
    return 0;
  }
}
