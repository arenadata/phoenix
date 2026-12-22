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
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hbase.Cell;
import org.apache.phoenix.backup.catalog.CellsFile;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestorePlanner;
import org.apache.phoenix.backup.restore.planner.RestoreRequest;
import org.apache.phoenix.backup.storage.BackupLayout;

/**
 * Reads the backup that a restore puts in place, and checks that it is still the one in the plan
 */
class BackupReader {

  private final Configuration conf;
  private final RestoreRequest request;
  private final RestorePlan plan;
  private final Map<String, String> snapshots;

  BackupReader(RestoreContext context) {
    this.conf = context.getConf();
    this.request = context.getRequest();
    this.plan = context.getPlan();
    this.snapshots = context.getBackupSnapshots();
  }

  TableBackup read() throws IOException, BackupException {
    BackupLayout layout = request.getLayout();
    FileSystem fs = layout.backupDir().getFileSystem(conf);
    Manifest manifest = ManifestIO.read(fs, layout.manifest());
    if (!RestorePlanner.manifestChecksum(manifest).equals(plan.getManifestChecksum())) {
      throw BackupException.conflictError(plan.getTable(), "backup changed since planning",
        "check the target and repeat restore planning");
    }
    List<BackupObject> tableAndIndexes = RestorePlanner.selectTableAndIndexes(request, manifest);
    List<Cell> cells = CellsFile.readChecked(fs, layout, manifest, "check the source backup");
    return new TableBackup(manifest, tableAndIndexes, cells, snapshots);
  }
}
