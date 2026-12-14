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

import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.AccessControlException;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupStatus;
import org.apache.phoenix.backup.storage.BackupScanner;
import org.apache.phoenix.backup.storage.BackupSummary;

import org.apache.phoenix.thirdparty.com.google.common.base.MoreObjects;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;

class ListCommand extends BaseCommand {

  private static final String TABLE = "table";

  @Override
  String name() {
    return "list";
  }

  @Override
  String description() {
    return "List the backups under root";
  }

  @Override
  Options options() {
    return new Options().addOption(rootOption("directory the backups were written under"))
      .addOption(optional(TABLE, "name",
        "only backups of this table (backups without readable manifest are not shown)"));
  }

  @Override
  int execute(CommandLine cmd, Configuration conf, Output out) throws Exception {
    String root = root(cmd, conf);
    Path path = new Path(root);
    String table = cmd.getOptionValue(TABLE);
    List<BackupSummary> backups;
    try {
      FileSystem fs = path.getFileSystem(conf);
      // only a backup stored in the cluster needs HBase, so first list as if no snapshot is in
      // the cluster, and ask HBase only when that marks a backup SNAPSHOTS_MISSING
      backups = BackupScanner.list(fs, path, table, Collections.emptySet());
      if (backups.stream().anyMatch(b -> b.getStatus() == BackupStatus.SNAPSHOTS_MISSING)) {
        backups = BackupScanner.list(fs, path, table, clusterSnapshots(conf));
      }
    } catch (FileNotFoundException e) {
      throw new BackupException(BackupErrorCode.BACKUP_NOT_FOUND, root,
        "the backup root does not exist", "check --root or " + ROOT_PROPERTY, e);
    } catch (AccessControlException e) {
      throw BackupException.permissionDenied(root, "cannot list the backup root", e,
        "run as a user who can read the backup root");
    }
    Map<String, Object> json = new LinkedHashMap<>();
    json.put("root", root);
    json.put("backups", backups);
    out.result(json, backups.isEmpty() ? "No backups under " + root : table(backups));
    return 0;
  }

  private static String table(List<BackupSummary> backups) {
    List<String[]> rows = new ArrayList<>();
    rows.add(new String[] { "BACKUP_ID", "STATUS", "CREATED_AT", "STORAGE", "TABLES" });
    for (BackupSummary s : backups) {
      rows.add(new String[] { s.getBackupId(), s.getStatus().name(), dash(s.getCreatedAt()),
        formatStorage(s.getStorage()),
        s.getTables().isEmpty() ? "-" : String.join(",", s.getTables()) });
    }
    int[] widths = new int[rows.get(0).length];
    for (String[] row : rows) {
      for (int i = 0; i < row.length; i++) {
        widths[i] = Math.max(widths[i], row[i].length());
      }
    }
    StringBuilder sb = new StringBuilder();
    for (String[] row : rows) {
      for (int i = 0; i < row.length; i++) {
        sb.append(i == row.length - 1 ? row[i] : String.format("%-" + widths[i] + "s  ", row[i]));
      }
      sb.append('\n');
    }
    return sb.toString().trim();
  }

  private static String dash(String value) {
    return MoreObjects.firstNonNull(value, "-");
  }
}
