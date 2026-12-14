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
package org.apache.phoenix.backup.storage;

import java.util.regex.Pattern;
import org.apache.hadoop.fs.Path;

import org.apache.phoenix.thirdparty.com.google.common.base.Preconditions;

/**
 * Paths of the files in one backup's directory, <root>/<backupId>: the manifest, the catalog cells
 * and schema in metadata/, and the exported snapshots in data/.
 */
public class BackupLayout {

  private static final Pattern SAFE_ID = Pattern.compile("[A-Za-z0-9_.-]+");

  private static final String CURRENT_DIR = ".";
  private static final String PARENT_DIR = "..";

  private static final String MANIFEST_FILE = "manifest.json";
  private static final String METADATA_DIR = "metadata";
  private static final String CATALOG_CELLS_FILE = "system-catalog.cells.pb";
  private static final String SCHEMA_SQL_FILE = "schema.sql";
  private static final String DATA_DIR = "data";

  private final Path backupDir;

  public BackupLayout(Path root, String backupId) {
    Preconditions.checkArgument(isSafeBackupId(backupId), "Incorrect backup id: '%s'", backupId);
    this.backupDir = new Path(root, backupId);
  }

  private static boolean isSafeBackupId(String backupId) {
    return backupId != null && SAFE_ID.matcher(backupId).matches() && !backupId.equals(CURRENT_DIR)
      && !backupId.equals(PARENT_DIR);
  }

  public Path backupDir() {
    return backupDir;
  }

  public Path manifest() {
    return new Path(backupDir, MANIFEST_FILE);
  }

  public Path metadataDir() {
    return new Path(backupDir, METADATA_DIR);
  }

  public Path catalogCells() {
    return new Path(metadataDir(), CATALOG_CELLS_FILE);
  }

  public Path schemaSql() {
    return new Path(metadataDir(), SCHEMA_SQL_FILE);
  }

  public Path dataDir() {
    return new Path(backupDir, DATA_DIR);
  }
}
