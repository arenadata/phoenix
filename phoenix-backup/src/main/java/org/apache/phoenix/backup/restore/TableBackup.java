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

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.hbase.Cell;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.restore.planner.RestorePlanner;

/**
 * Backup of one table with its indexes: their definitions, and one HBase snapshot for each HBase
 * table. A backup in the backup directory can hold several tables, this is always one of them.
 * <p>
 * A restore works with two of them. One is from the backup that the user chose. The other is the
 * safety backup: the table as it was just before the restore replaced it. A rollback puts it back.
 */
class TableBackup {

  private final Manifest manifest;
  private final List<BackupObject> objects;
  private final List<Cell> cells;
  private final SavedSystemCatalogRows rows;
  private final Map<String, String> snapshots;

  TableBackup(Manifest manifest, List<BackupObject> objects, List<Cell> cells,
    Map<String, String> snapshots) throws BackupException {
    this.manifest = manifest;
    this.objects = objects;
    this.cells = cells;
    this.rows =
      RestorePlanner.prepareCatalog(objects, cells, manifest.getSource().isNamespaceMapping());
    this.snapshots = Collections.unmodifiableMap(new TreeMap<>(snapshots));
  }

  String getId() {
    return manifest.getBackupId();
  }

  Manifest getManifest() {
    return manifest;
  }

  List<BackupObject> getObjects() {
    return objects;
  }

  List<Cell> getCells() {
    return cells;
  }

  /** The same rows as {@link #getCells()}, ready to be registered in Phoenix */
  SavedSystemCatalogRows getRows() {
    return rows;
  }

  Map<String, String> getSnapshots() {
    return snapshots;
  }

  /** {@code Long.MIN_VALUE} if the table has no local indexes */
  long highestLocalIndexId() {
    return objects.stream().filter(BackupObject::isLocalIndex)
      .mapToLong(index -> Long.parseLong(index.getViewIndexId())).max().orElse(Long.MIN_VALUE);
  }
}
