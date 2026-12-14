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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.phoenix.backup.catalog.CellsFile;
import org.apache.phoenix.backup.catalog.format.CatalogCellFormat;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.BackupOptions;
import org.apache.phoenix.backup.model.BackupStatus;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.SourceInfo;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.backup.storage.BackupScanner;

import org.apache.phoenix.thirdparty.com.google.common.base.MoreObjects;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;

class DescribeCommand extends BaseCommand {

  private static final String BACKUP = "backup";
  private static final String CATALOG = "catalog";

  @Override
  String name() {
    return "describe";
  }

  @Override
  String description() {
    return "Show what backup contains";
  }

  @Override
  Options options() {
    return new Options().addOption(required(BACKUP, "id", "the backup ID, as 'list' shows it"))
      .addOption(rootOption("directory the backup was written under"))
      .addOption(flag(CATALOG, "also show the catalog cells the backup holds, decoded"));
  }

  @Override
  int execute(CommandLine cmd, Configuration conf, Output out) throws Exception {
    String id = cmd.getOptionValue(BACKUP);
    Path root = new Path(root(cmd, conf));
    BackupLayout layout;
    try {
      layout = new BackupLayout(root, id);
    } catch (IllegalArgumentException e) {
      throw new BackupException(BackupErrorCode.USAGE, null, e.getMessage(),
        "give a backup ID as 'list' shows it", e);
    }

    FileSystem fs = root.getFileSystem(conf);
    Manifest manifest = ManifestIO.read(fs, layout.manifest());
    // only backup stored in the cluster needs HBase
    BackupStatus status = BackupScanner.inClusterOnly(manifest)
      ? BackupScanner.status(manifest, clusterSnapshots(conf))
      : BackupStatus.COMPLETE;
    Map<String, Object> json = new LinkedHashMap<>();
    json.put("backupId", manifest.getBackupId());
    json.put("backupStatus", status);
    json.put("location", layout.backupDir().toString());
    json.put("manifest", manifest);
    String text = text(manifest, layout, status);

    if (cmd.hasOption(CATALOG)) {
      List<Cell> cells = readCatalogCells(fs, layout, manifest);
      json.put("catalogCells", CatalogCellFormat.toJson(cells));
      text += "\n" + catalogText(cells);
    }
    out.result(json, text);
    return 0;
  }

  private static List<Cell> readCatalogCells(FileSystem fs, BackupLayout layout, Manifest m)
    throws IOException, BackupException {
    return CellsFile.readChecked(fs, layout, m, "describe the backup without --catalog");
  }

  private static String catalogText(List<Cell> cells) {
    StringBuilder sb = new StringBuilder("Catalog cells (").append(cells.size()).append("):");
    if (!cells.isEmpty()) {
      for (String line : CatalogCellFormat.toText(cells).split("\n")) {
        sb.append("\n  ").append(line);
      }
    }
    return sb.toString();
  }

  private static String text(Manifest m, BackupLayout layout, BackupStatus status) {
    StringBuilder sb = new StringBuilder();
    sb.append("Backup ").append(m.getBackupId()).append(' ').append(status).append('\n');
    line(sb, "Created",
      m.getCreatedAt() + (m.getCreatedBy() == null ? "" : " by " + m.getCreatedBy()));
    line(sb, "Location", layout.backupDir().toString());

    BackupOptions options = m.getOptions();
    if (options != null) {
      line(sb, "Storage", formatStorage(options.getStorage()));
      line(sb, "Tables", String.join(", ", nullToEmpty(options.getTables())));
    }

    SourceInfo source = m.getSource();
    if (source != null) {
      line(sb, "Source",
        "Phoenix " + source.getPhoenixVersion() + ", HBase " + source.getHbaseVersion()
          + ", cluster " + source.getClusterId() + ", namespace mapping "
          + (source.isNamespaceMapping() ? "on" : "off"));
    }

    Map<String, String> snapshots = new HashMap<>();
    for (PhysicalTableEntry t : nullToEmpty(m.getPhysicalTables())) {
      snapshots.put(t.getName(), t.getSnapshot());
    }
    List<String[]> rows = new ArrayList<>();
    for (BackupObject o : nullToEmpty(m.getObjects())) {
      rows.add(new String[] { String.valueOf(o.getType()), o.ref().getFullName(),
        MoreObjects.firstNonNull(o.getIndexType(), ""),
        "snapshot " + snapshots.getOrDefault(o.getPhysicalTable(), "-") });
    }
    sb.append("Objects:\n");
    int[] widths = { 1, 1, 1, 1 };
    for (String[] row : rows) {
      for (int i = 0; i < row.length; i++) {
        widths[i] = Math.max(widths[i], row[i].length());
      }
    }
    for (String[] row : rows) {
      sb.append(
        String.format("  %-" + widths[0] + "s  %-" + widths[1] + "s  %-" + widths[2] + "s  %s%n",
          row[0], row[1], row[2], row[3]));
    }
    List<String> warnings = nullToEmpty(m.getWarnings());
    if (!warnings.isEmpty()) {
      sb.append("Warnings:\n");
      for (String w : warnings) {
        sb.append("  ").append(w).append('\n');
      }
    }
    return sb.toString().trim();
  }

  private static void line(StringBuilder sb, String label, String value) {
    sb.append(String.format("%-10s%s%n", label + ":", value));
  }

  private static <T> List<T> nullToEmpty(List<T> list) {
    return MoreObjects.firstNonNull(list, Collections.emptyList());
  }
}
