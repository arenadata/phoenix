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
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.restore.RestoreService;
import org.apache.phoenix.backup.restore.planner.NewIndexPolicy;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestorePlanner;
import org.apache.phoenix.backup.restore.planner.RestoreRequest;
import org.apache.phoenix.jdbc.PhoenixConnection;

import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;

class RestoreCommand extends BaseCommand {
  @Override
  String name() {
    return "restore";
  }

  @Override
  String description() {
    return "Preview or execute in-place restore of one table and its indexes";
  }

  @Override
  Options options() {
    return new Options().addOption(required("backup", "id", "backup ID"))
      .addOption(required("table", "name", "root table in the backup"))
      .addOption(rootOption("backup directory"))
      .addOption(flag(DRY_RUN, "compare backup and live catalog"))
      .addOption(flag("execute",
        "replace data and schema. Pause target writes and DDL through verification"))
      .addOption(optional("on-new-index", "drop", "drop the indexes created after the backup"));
  }

  @Override
  int execute(CommandLine cmd, Configuration conf, Output out) throws Exception {
    if (cmd.hasOption(DRY_RUN) == cmd.hasOption("execute")) {
      throw new BackupException(BackupErrorCode.USAGE, cmd.getOptionValue("table"),
        "choose one restore mode", "pass --dry-run or --execute");
    }
    NewIndexPolicy policy = NewIndexPolicy.FAIL;
    if (cmd.hasOption("on-new-index")) {
      if (!"drop".equals(cmd.getOptionValue("on-new-index"))) {
        throw new BackupException(BackupErrorCode.USAGE, null, "invalid new index policy",
          "use drop");
      }
      policy = NewIndexPolicy.DROP;
    }
    String backup = cmd.getOptionValue("backup");
    RestoreRequest r = new RestoreRequest(new Path(root(cmd, conf)), backup,
      cmd.getOptionValue("table"), policy);
    JournalStore journalStore = new JournalStore(conf, r.getBackupRoot());
    journalStore.checkStorage();
    RestorePlan plan;
    PhoenixConnection connection = connect(conf);
    try {
      plan = new RestorePlanner(connection, conf).plan(r);
      if (cmd.hasOption("execute") && !plan.hasConflicts()) {
        RestoreJournal result;
        try {
          result = new RestoreService(connection, conf).restore(r, plan, out.operationId());
        } catch (BackupException failure) {
          return restoreError(journalStore, failure, out);
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("backupId", backup);
        fields.put("table", result.getTable());
        fields.put("dryRun", false);
        fields.put("state", result.getState());
        fields.put("safetyBackupId", result.getSafetyBackupId());
        fields.put("verification", result.getVerification());
        printWarnings(result.getVerification(), out);
        String restored = "Restored " + result.getTable() + " from " + backup + " and verified "
          + result.getVerification().getPhoenixRowCount() + " rows";
        String safetyBackup =
          result.isPreviouslyAbsent() ? "" : ". Safety backup " + result.getSafetyBackupId();
        out.result(fields, restored + safetyBackup);
        return 0;
      }
    } finally {
      closeQuietly(connection);
    }
    Map<String, Object> fields = new LinkedHashMap<>();
    fields.put("backupId", backup);
    fields.put("table", r.getTable());
    fields.put("dryRun", cmd.hasOption(DRY_RUN));
    fields.put("plan", plan);
    if (plan.hasConflicts()) {
      return out.error(new BackupException(BackupErrorCode.CONFLICT, r.getTable(), plan.print(),
        "resolve the reported conflicts and repeat the dry run"), fields);
    }
    out.result(fields, "Dry run for " + r.getTable() + " from " + backup + "\n" + plan.print());
    return 0;
  }
}
