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
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.SequenceKey;

/**
 * Checks that a clone can run and describes its steps.
 * <p>
 * Checks:
 * <ul>
 * <li>the backup is complete</li>
 * <li>it was taken with this Phoenix catalog version</li>
 * <li>no target Phoenix object or HBase table exists</li>
 * <li>the HBase namespace of the target exists</li>
 * <li>each snapshot is listed</li>
 * </ul>
 */
public class ClonePlanner {

  private final PhoenixConnection connection;
  private final Admin admin;
  private final Configuration conf;
  private final BackupSnapshotChecker snapshotChecker;

  public ClonePlanner(PhoenixConnection connection, Admin admin, Configuration conf) {
    this.connection = connection;
    this.admin = admin;
    this.conf = conf;
    this.snapshotChecker = new BackupSnapshotChecker(admin, conf);
  }

  public ClonePlan plan(CloneRequest request, Manifest manifest, NameMapper nameMapper,
    String operationId) throws BackupException, SQLException {
    BackupCompatibility.check(manifest, connection);
    List<BackupObject> objects = mappedObjects(manifest, nameMapper);
    List<PhysicalTableEntry> snapshots = BackupSnapshotChecker.snapshots(manifest, objects);
    checkTargetsFree(nameMapper, snapshots);
    Long maxLocalIndexId = maxLocalIndexId(manifest, objects);
    LocalIndexSequence sequence = new LocalIndexSequence(connection);
    SequenceKey sequenceKey =
      sequence.key(nameMapper.getCloneTable(), nameMapper.isNamespaceMapped());
    checkSequenceKey(sequence, sequenceKey);

    Path dataDir =
      manifest.getOptions().getStorage().contains(StorageMode.EXPORT) ? dataDir(request) : null;
    List<PhysicalTableEntry> imports = snapshotChecker.requireSnapshotImport(manifest, snapshots,
      dataDir, isFromThisCluster(manifest));
    ClonePlan plan = new ClonePlan();
    Map<String, String> imported = new HashMap<>();
    for (PhysicalTableEntry e : imports) {
      String name = BackupIds.importedSnapshotName(e.getSnapshot(), operationId);
      imported.put(e.getSnapshot(), name);
      plan.add(ClonePlan.StepKind.IMPORT_SNAPSHOT,
        SnapshotDescriptionUtils.getCompletedSnapshotDir(e.getSnapshot(), dataDir).toString(), name,
        "copy the snapshot of " + e.getName() + " from the backup into the cluster");
    }
    String targetData = nameMapper.getClonePhysicalName(objects.get(0).getPhysicalTable());
    for (PhysicalTableEntry e : snapshots) {
      plan.add(ClonePlan.StepKind.CLONE_SNAPSHOT,
        imported.getOrDefault(e.getSnapshot(), e.getSnapshot()),
        nameMapper.getClonePhysicalName(e.getName()), "clone the snapshot of " + e.getName()
          + ". Its DATA_TABLE_NAME attribute, if set, becomes " + targetData);
    }
    for (BackupObject obj : objects) {
      plan.add(ClonePlan.StepKind.WRITE_METADATA, obj.ref().getFullName(),
        nameMapper.getCloneObjName(obj.ref()).getFullName(), "create the " + describe(obj)
          + " from the backup's catalog rows of " + obj.ref().getFullName());
    }
    if (maxLocalIndexId != null) {
      plan.add(ClonePlan.StepKind.CREATE_INDEX_ID_SEQUENCE, null,
        LocalIndexSequence.nameOf(sequenceKey), "start at " + (maxLocalIndexId + 1)
          + ", after the highest cloned local index ID " + maxLocalIndexId);
    }
    plan.add(ClonePlan.StepKind.VERIFY, null, nameMapper.getCloneTable().getFullName(),
      "compare column definitions, cells and row counts with the backup, and check "
        + (objects.size() - 1) + " indexes");
    return plan;
  }

  private boolean isFromThisCluster(Manifest manifest) throws BackupException {
    try {
      return BackupCompatibility.isSameCluster(manifest, BackupCompatibility.clusterId(admin));
    } catch (IOException e) {
      throw internalError("cannot read the cluster ID: " + e.getMessage(), e);
    }
  }

  private static List<BackupObject> mappedObjects(Manifest manifest, NameMapper nameMapper) {
    List<BackupObject> objects = new ArrayList<>();
    manifest.getObjects().forEach(o -> {
      if (o.ref().equals(nameMapper.getBackupTable())) {
        objects.add(0, o);
      } else if (nameMapper.backupObjName2CloneObjName().containsKey(o.ref())) {
        objects.add(o);
      }
    });
    return objects;
  }

  private void checkTargetsFree(NameMapper nameMapper, List<PhysicalTableEntry> snapshots)
    throws BackupException, SQLException {
    for (ObjectRef target : nameMapper.backupObjName2CloneObjName().values()) {
      if (TableLookup.lookupNoCache(connection, target.getFullName()) != null) {
        throw BackupException.conflictError(target.getFullName(),
          target.getFullName() + " already exists",
          "choose another target name or drop " + target.getFullName());
      }
    }
    List<String> targets = new ArrayList<>();
    for (PhysicalTableEntry e : snapshots) {
      String target = nameMapper.getClonePhysicalName(e.getName());
      targets.add(target);
      try {
        boolean exists = admin.tableExists(TableName.valueOf(target));
        if (exists) {
          throw BackupException.conflictError(target,
            "HBase table " + target + " already exists, though Phoenix doesn't know it",
            "choose another target name or disable and drop the HBase table " + target);
        }
      } catch (IOException ex) {
        throw internalError(
          "cannot check whether HBase table " + target + " exists: " + ex.getMessage(), ex);
      }
    }
    BackupCompatibility.checkNamespacesExist(admin, targets);
  }

  private void checkSequenceKey(LocalIndexSequence sequence, SequenceKey key)
    throws BackupException, SQLException {
    if (sequence.exists(key)) {
      String name = LocalIndexSequence.nameOf(key);
      throw BackupException.conflictError(name,
        "sequence " + name + " already exists: the clone local index IDs would come from"
          + " it, and a failed clone would delete it",
        "choose another target name or drop the sequence " + name);
    }
  }

  private static Long maxLocalIndexId(Manifest manifest, List<BackupObject> objects)
    throws BackupException {
    Long max = null;
    for (BackupObject o : objects) {
      if (o.isLocalIndex()) {
        long id;
        try {
          id = Long.parseLong(o.getViewIndexId());
        } catch (NumberFormatException e) {
          throw BackupException.corruptError(o.ref().getFullName(),
            "local index " + o.ref().getFullName() + " in backup " + manifest.getBackupId()
              + " has index ID " + o.getViewIndexId(),
            e);
        }
        max = max == null ? id : Math.max(max, id);
      }
    }
    return max;
  }

  private Path dataDir(CloneRequest r) throws BackupException {
    Path dataDir = new BackupLayout(new Path(r.getBackupRootDir()), r.getBackupId()).dataDir();
    try {
      FileSystem fs = dataDir.getFileSystem(conf);
      return fs.makeQualified(dataDir);
    } catch (IOException e) {
      throw internalError("cannot open " + dataDir + ": " + e.getMessage(), e);
    }
  }

  private static String describe(BackupObject o) {
    return o.getIndexType() == null ? "table" : o.getIndexType().toLowerCase() + " index";
  }

  private static BackupException internalError(String message, Throwable cause) {
    return new BackupException(BackupErrorCode.INTERNAL, null, message,
      "check the cluster is reachable then plan again", cause);
  }
}
