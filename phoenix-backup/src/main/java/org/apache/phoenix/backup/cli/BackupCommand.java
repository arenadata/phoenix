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

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.backup.BackupRequest;
import org.apache.phoenix.backup.backup.BackupResult;
import org.apache.phoenix.backup.backup.BackupService;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.BackupStatus;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.jdbc.PhoenixConnection;

import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;

class BackupCommand extends BaseCommand {

  private static final String TABLES = "tables";
  private static final String STORAGE = "storage";

  @Override
  String name() {
    return "backup";
  }

  @Override
  String description() {
    return "Backup tables, with all their indexes in one operation";
  }

  @Override
  Options options() {
    return new Options()
      .addOption(required(TABLES, "t1,t2",
        "tables to backup: full names (SCHEMA.TABLE), comma-separated, their indexes are"
          + " included"))
      .addOption(rootOption("directory the backup is written under, e.g. hdfs:///backups/phoenix"))
      .addOption(optional(STORAGE, "modes",
        "where to keep the data, comma-separated: export (copy it to the root), in-cluster"
          + " (keep the snapshots in this cluster) or both (default: export)"))
      .addOption(flag(DRY_RUN, "check the tables and show what would be backup, changes nothing"));
  }

  @Override
  int execute(CommandLine cmd, Configuration conf, Output out) throws Exception {
    BackupRequest request = new BackupRequest();
    request.setOperationId(out.operationId());
    request.setTables(split(cmd.getOptionValue(TABLES)));
    request.setRoot(root(cmd, conf));
    request.setStorage(parseStorage(cmd.getOptionValue(STORAGE, "export")));
    request.setDryRun(cmd.hasOption(DRY_RUN));

    BackupResult result;
    PhoenixConnection conn = connect(conf);
    try {
      result = new BackupService(conn, conf).backup(request);
    } finally {
      closeQuietly(conn);
    }
    for (String warning : result.getWarnings()) {
      out.progress("Warning: " + warning);
    }

    List<String> objects = new ArrayList<>();
    for (BackupObject obj : result.getBackupSet().getObjects()) {
      objects.add(obj.ref().getFullName());
    }

    Map<String, Object> json = new LinkedHashMap<>();
    if (!request.isDryRun()) {
      json.put("backupId", result.getBackupId());
    }
    json.put("dryRun", request.isDryRun());
    json.put("storage", request.getStorage());
    json.put("objects", objects);
    json.put("warnings", result.getWarnings());

    if (request.isDryRun()) {
      json.put("physicalTables", result.getBackupSet().physicalTablesInSnapshotOrder());
      out.result(json, "Dry run: the backup would include " + objects.size() + " objects: "
        + String.join(", ", objects) + ". nothing was changed");
      return 0;
    }
    Manifest manifest = result.getManifest();
    List<String> snapshots = snapshotNames(manifest);
    String location =
      new BackupLayout(new Path(request.getRoot()), result.getBackupId()).backupDir().toString();
    json.put("snapshots", snapshots);
    json.put("location", location);
    out.result(json, "Backup " + result.getBackupId() + " " + BackupStatus.COMPLETE + ": "
      + objects.size() + " objects, " + snapshots.size() + " snapshots, " + location);
    return 0;
  }

  static Set<StorageMode> parseStorage(String value) throws BackupException {
    Set<StorageMode> modes = EnumSet.noneOf(StorageMode.class);
    for (String name : split(value)) {
      try {
        modes.add(StorageMode.valueOf(name.toUpperCase().replace('-', '_')));
      } catch (IllegalArgumentException e) {
        throw storageUsageError("unknown storage mode '" + name + "'");
      }
    }
    if (modes.isEmpty()) {
      throw storageUsageError("no storage mode passed");
    }
    return modes;
  }

  private static BackupException storageUsageError(String message) {
    return new BackupException(BackupErrorCode.USAGE, null, message,
      "use --storage export, in-cluster or export,in-cluster");
  }

  private static List<String> split(String tables) {
    List<String> names = new ArrayList<>();
    for (String name : tables.split(",")) {
      if (!name.trim().isEmpty()) {
        names.add(name.trim());
      }
    }
    return names;
  }

  static List<String> snapshotNames(Manifest manifest) {
    return manifest.getPhysicalTables().stream().map(PhysicalTableEntry::getSnapshot)
      .collect(Collectors.toList());
  }
}
