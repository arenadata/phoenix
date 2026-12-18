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
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.restore.CloneRequest;
import org.apache.phoenix.backup.restore.CloneResult;
import org.apache.phoenix.backup.restore.CloneService;
import org.apache.phoenix.jdbc.PhoenixConnection;

import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;

class CloneCommand extends BaseCommand {

  private static final String BACKUP = "backup";
  private static final String TABLE = "table";
  private static final String AS = "as";
  private static final String MAP = "map";

  @Override
  String name() {
    return "clone";
  }

  @Override
  String description() {
    return "Clone table with its indexes from backup with new name";
  }

  @Override
  Options options() {
    return new Options().addOption(required(BACKUP, "id", "the backup ID, as 'list' shows it"))
      .addOption(required(TABLE, "name", "the table in the backup, e.g. SALES.ORDERS"))
      .addOption(required(AS, "name", "full name of the new table, e.g. SALES_NEW.ORDERS"))
      .addOption(rootOption("directory the backup was written under"))
      .addOption(optional(MAP, "OLD=NEW",
        "new full name for an index (default <NEW_TABLE>_<OLD_INDEX>), repeat for more indexes"))
      .addOption(
        flag(DRY_RUN, "check the backup and the target and show the plan, change nothing"));
  }

  @Override
  int execute(CommandLine cmd, Configuration conf, Output out) throws Exception {
    CloneRequest request = new CloneRequest();
    request.setOperationId(out.operationId());
    request.setNameOverrides(overrides(cmd.getOptionValues(MAP)));
    request.setBackupRootDir(root(cmd, conf));
    request.setBackupId(cmd.getOptionValue(BACKUP));
    request.setSourceTable(cmd.getOptionValue(TABLE));
    request.setTargetTable(cmd.getOptionValue(AS));
    request.setDryRun(cmd.hasOption(DRY_RUN));

    CloneResult result;
    PhoenixConnection connection = connect(conf);
    try {
      result = new CloneService(connection, conf).clone(request);
    } finally {
      closeQuietly(connection);
    }

    Map<String, Object> json = new LinkedHashMap<>();
    json.put("backupId", request.getBackupId());
    json.put("table", request.getSourceTable());
    json.put("target", request.getTargetTable());
    json.put("dryRun", request.isDryRun());
    json.put("plan", result.getPlan().getSteps());

    if (request.isDryRun()) {
      out.result(json,
        "Dry run: plan to clone " + request.getSourceTable() + " from backup "
          + request.getBackupId() + " as " + request.getTargetTable() + ":\n"
          + result.getPlan().print().trim());
      return 0;
    }

    Map<String, String> created = result.getCreatedObjects();
    // the table comes first, its name as Phoenix normalized it
    String target =
      created.isEmpty() ? request.getTargetTable() : created.values().iterator().next();

    for (Map.Entry<String, String> e : created.entrySet()) {
      out.progress("Created " + e.getValue() + " from " + e.getKey());
    }
    for (String warning : result.getWarnings()) {
      out.progress("Warning: " + warning);
    }
    json.put("target", target);
    json.put("objects", result.getCreatedObjects());
    json.put("warnings", result.getWarnings());
    json.put("verification", result.getReport());
    out.result(json, "Clone " + target + " created from backup " + request.getBackupId()
      + "; verification passed");
    return 0;
  }

  private static Map<String, String> overrides(String[] values) throws BackupException {
    Map<String, String> map = new LinkedHashMap<>();
    if (values == null) {
      return map;
    }
    for (String value : values) {
      int eq = value.indexOf('=');
      if (eq <= 0 || eq == value.length() - 1) {
        throw new BackupException(BackupErrorCode.USAGE, null,
          "--map takes OLD=NEW, got '" + value + "'",
          "give full index names, e.g. --map SALES.ORDERS_IDX=SALES_NEW.ORDERS_BY_DATE");
      }
      map.put(value.substring(0, eq).trim(), value.substring(eq + 1).trim());
    }
    return map;
  }
}
