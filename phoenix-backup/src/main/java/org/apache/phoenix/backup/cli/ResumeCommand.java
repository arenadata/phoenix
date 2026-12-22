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
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.restore.RestoreService;
import org.apache.phoenix.backup.restore.planner.HBaseStorageState;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;

class ResumeCommand extends BaseCommand {

  private static final String ROLLBACK = "rollback";

  @Override
  String name() {
    return "resume";
  }

  @Override
  String description() {
    return "Finish an interrupted restore, or repeat a failed rollback. Check that its"
      + " process has stopped, and keep target writes and DDL paused until this ends";
  }

  @Override
  Options options() {
    return new Options().addOption(required("operation", "id", "interrupted restore operation ID"))
      .addOption(rootOption("original backup directory"))
      .addOption(flag(ROLLBACK, "put the original table back instead of finishing the restore"));
  }

  @Override
  int execute(CommandLine cmd, Configuration conf, Output out) throws Exception {
    Path root = new Path(root(cmd, conf));
    PhoenixConnection connection = connect(conf);
    try {
      RestoreJournal journal = new RestoreService(connection, conf).resume(root, out.operationId(),
        cmd.hasOption(ROLLBACK));
      if (journal.getState() == RestoreState.FAILED) {
        Map<String, Object> fields = rollbackFields(journal);
        printWarnings(journal.getRollbackVerification(), out);
        if (journal.isStarted(RestorePhase.SWITCH)) {
          printWarnings(lateTableWarnings(journal.getPlan().getHBaseStates()), out);
        }
        String result = "restore " + journal.getOperationId()
          + " is not applied, the table is back as it was before the restore";
        if (!cmd.hasOption(ROLLBACK)) {
          BackupErrorCode code =
            journal.getFailureCode() == null ? BackupErrorCode.INTERNAL : journal.getFailureCode();
          return out.error(
            new BackupException(code, journal.getTable(), result, journal.getNextStep()), fields);
        }
        out.result(fields, journal.getTable() + ": " + result);
        return 0;
      }
      Map<String, Object> fields = new LinkedHashMap<>();
      fields.put("state", journal.getState());
      fields.put("table", journal.getTable());
      fields.put("backupId", journal.getBackupId());
      fields.put("safetyBackupId", journal.getSafetyBackupId());
      fields.put("verification", journal.getVerification());
      printWarnings(journal.getVerification(), out);
      out.result(fields,
        "Resumed and verified restore " + journal.getOperationId() + " of " + journal.getTable());
      return 0;
    } catch (BackupException failure) {
      return restoreError(new JournalStore(conf, root), failure, out);
    } finally {
      closeQuietly(connection);
    }
  }

  /**
   * HBase can still work on a request of the stopped process, and create a table after the rollback
   * has looked for it. Only possible for a table that didn't exist before the restore.
   */
  static List<String> lateTableWarnings(Map<String, HBaseStorageState> statesBeforeRestore) {
    return statesBeforeRestore.entrySet().stream().filter(state -> !state.getValue().isPresent())
      .map(state -> "HBase can still create table " + state.getKey() + " for the stopped process."
        + " Check it in a few minutes: run the restore with --dry-run, or look for the table in"
        + " the HBase shell")
      .collect(Collectors.toList());
  }
}
