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
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.NamespaceNotFoundException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.phoenix.backup.backup.BackupExporter;
import org.apache.phoenix.backup.backup.SnapshotManager;
import org.apache.phoenix.backup.catalog.CatalogRows;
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
import org.apache.phoenix.schema.PNameFactory;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.SequenceKey;
import org.apache.phoenix.schema.TableNotFoundException;
import org.apache.phoenix.util.MetaDataUtil;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.SchemaUtil;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

/**
 * Checks that a clone can run and describe its steps.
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

  public ClonePlanner(PhoenixConnection connection, Admin admin, Configuration conf) {
    this.connection = connection;
    this.admin = admin;
    this.conf = conf;
  }

  public ClonePlan plan(CloneRequest request, Manifest manifest, NameMapper nameMapper,
    String operationId) throws BackupException, SQLException {
    checkManifest(manifest, nameMapper);
    List<BackupObject> objects = mappedObjects(manifest, nameMapper);
    List<PhysicalTableEntry> snapshots = snapshots(manifest, objects);
    checkTargetsFree(nameMapper, snapshots);
    Long maxLocalIndexId = maxLocalIndexId(manifest, objects);
    SequenceKey sequence = sequenceKey(nameMapper, objects.get(0));
    checkSequenceFree(sequence);

    Map<String, SnapshotDescription> inClusterSnapshots = snapshotsInCluster(snapshots);
    List<PhysicalTableEntry> imports = new ArrayList<>();
    Path dataDir = null;
    long now = System.currentTimeMillis();
    if (manifest.getOptions().getStorage().contains(StorageMode.EXPORT)) {
      dataDir = dataDir(request);
      BackupExporter exporter = new BackupExporter(conf);
      for (PhysicalTableEntry e : snapshots) {
        SnapshotDescription found = inClusterSnapshots.get(e.getSnapshot());
        // an expired snapshot can't be cloned: import the exported copy, verify refuses it if
        // it expired too
        if (!isBackupSnapshot(e, found) || isExpired(found, now)) {
          exporter.verify(e, dataDir);
          imports.add(e);
        }
      }
      if (!imports.isEmpty()) {
        exporter.checkClusterAccess(FsAction.WRITE);
      }
    } else {
      for (PhysicalTableEntry e : snapshots) {
        checkInClusterSnapshot(manifest.getBackupId(), e, inClusterSnapshots.get(e.getSnapshot()),
          now);
      }
    }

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
          + " its DATA_TABLE_NAME attribute, if set, becomes " + targetData);
    }
    for (BackupObject obj : objects) {
      plan.add(ClonePlan.StepKind.WRITE_METADATA, obj.ref().getFullName(),
        nameMapper.getCloneObjName(obj.ref()).getFullName(), "create the " + describe(obj)
          + " from the backup's catalog" + " rows of " + obj.ref().getFullName());
    }
    if (maxLocalIndexId != null) {
      plan.add(ClonePlan.StepKind.CREATE_INDEX_ID_SEQUENCE, null, name(sequence), "start at "
        + (maxLocalIndexId + 1) + ", after the highest cloned local index ID " + maxLocalIndexId);
    }
    plan.add(ClonePlan.StepKind.VERIFY, null, nameMapper.getCloneTable().getFullName(),
      "compare row counts, read sample rows and check " + (objects.size() - 1) + " indexes");
    return plan;
  }

  private void checkManifest(Manifest manifest, NameMapper nameMapper)
    throws BackupException, SQLException {
    String id = manifest.getBackupId();
    if (
      manifest.getSource() == null || manifest.getOptions() == null
        || manifest.getOptions().getStorage() == null
        || manifest.getOptions().getStorage().isEmpty()
    ) {
      throw new BackupException(BackupErrorCode.BACKUP_CORRUPT, id,
        "the manifest of backup " + id + " has no source cluster or storage mode",
        "use another backup");
    }
    checkCatalogVersion(id, manifest.getSource().getCatalogVersion(),
      CatalogRows.catalogVersion(connection));
    boolean namespaceMapped = SchemaUtil.isNamespaceMappingEnabled(PTableType.TABLE,
      connection.getQueryServices().getConfiguration());
    if (manifest.getSource().isNamespaceMapping() != namespaceMapped) {
      throw new BackupException(BackupErrorCode.INCOMPATIBLE_VERSION, id,
        "backup " + id + " was taken with namespace mapping "
          + onOff(manifest.getSource().isNamespaceMapping()) + ", this cluster has it "
          + onOff(namespaceMapped),
        "clone to a cluster where phoenix.schema.isNamespaceMappingEnabled is "
          + manifest.getSource().isNamespaceMapping());
    }
    if (nameMapper.isNamespaceMapped() != namespaceMapped) {
      throw new IllegalArgumentException(
        "the name mapping is for namespace mapping " + onOff(nameMapper.isNamespaceMapped()));
    }
  }

  @VisibleForTesting
  static void checkCatalogVersion(String backupId, long backupVersion, long clusterVersion)
    throws BackupException {
    if (backupVersion > clusterVersion) {
      throw new BackupException(BackupErrorCode.INCOMPATIBLE_VERSION, backupId,
        "backup " + backupId + " has catalog version " + backupVersion
          + ", newer than this cluster " + clusterVersion,
        "clone into cluster with the same or a newer Phoenix catalog version");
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

  private static List<PhysicalTableEntry> snapshots(Manifest manifest, List<BackupObject> objects)
    throws BackupException {
    Set<String> neededTables = new LinkedHashSet<>();
    for (BackupObject o : objects) {
      if (!isLocalIndex(o)) {
        neededTables.add(o.getPhysicalTable());
      }
    }
    List<PhysicalTableEntry> snapshots = new ArrayList<>();
    if (manifest.getPhysicalTables() != null) {
      for (PhysicalTableEntry e : manifest.getPhysicalTables()) {
        if (neededTables.remove(e.getName())) {
          snapshots.add(e);
        }
      }
    }
    if (!neededTables.isEmpty()) {
      String table = neededTables.iterator().next();
      throw new BackupException(BackupErrorCode.BACKUP_CORRUPT, table,
        "the manifest of backup " + manifest.getBackupId() + " lists no snapshot of " + table,
        "use another backup");
    }
    return snapshots;
  }

  private void checkTargetsFree(NameMapper nameMapper, List<PhysicalTableEntry> snapshots)
    throws BackupException, SQLException {
    for (ObjectRef target : nameMapper.backupObjName2CloneObjName().values()) {
      try {
        PhoenixRuntime.getTableNoCache(connection, target.getFullName());
      } catch (TableNotFoundException e) {
        continue;
      }
      throw conflict(target.getFullName(), target.getFullName() + " already exists",
        "choose another target name or drop " + target.getFullName());
    }
    List<String> targets = new ArrayList<>();
    for (PhysicalTableEntry e : snapshots) {
      String target = nameMapper.getClonePhysicalName(e.getName());
      targets.add(target);
      try {
        boolean exists = admin.tableExists(TableName.valueOf(target));
        if (exists) {
          throw conflict(target,
            "HBase table " + target + " already exists, though Phoenix doesn't know it",
            "choose another target name or disable and drop the HBase table " + target);
        }
      } catch (IOException ex) {
        throw internalError(
          "cannot check whether HBase table " + target + " exists: " + ex.getMessage(), ex);
      }
    }
    checkNamespacesExist(admin, targets);
  }

  /**
   * HBase can't clone snapshot into namespace that doesn't exist. With namespace mapping,
   * CREATE SCHEMA makes the schema namespace, and the clone doesn't run it.
   */
  static void checkNamespacesExist(Admin admin, Collection<String> hbaseTables)
    throws BackupException {
    Set<String> namespaces = new LinkedHashSet<>();
    for (String table : hbaseTables) {
      String namespace = TableName.valueOf(table).getNamespaceAsString();
      if (!NamespaceDescriptor.DEFAULT_NAMESPACE_NAME_STR.equals(namespace)) {
        namespaces.add(namespace);
      }
    }
    for (String namespace : namespaces) {
      try {
        admin.getNamespaceDescriptor(namespace);
      } catch (NamespaceNotFoundException e) {
        throw new BackupException(BackupErrorCode.PRECONDITION_FAILED, namespace,
          "the HBase namespace " + namespace + " of the clone does not exist",
          "create the schema with CREATE SCHEMA " + SchemaUtil.getEscapedArgument(namespace)
            + ", then clone again",
          e);
      } catch (IOException e) {
        throw internalError(
          "cannot check whether HBase namespace " + namespace + " exists: " + e.getMessage(), e);
      }
    }
  }

  private void checkSequenceFree(SequenceKey seqKey) throws BackupException, SQLException {
    boolean noSchema = seqKey.getSchemaName() == null || seqKey.getSchemaName().isEmpty();
    String sql = "SELECT COUNT(*) FROM SYSTEM.\"SEQUENCE\" WHERE SEQUENCE_SCHEMA "
      + (noSchema ? "IS NULL" : "= ?") + " AND SEQUENCE_NAME = ?";
    try (PreparedStatement ps = connection.prepareStatement(sql)) {
      int pos = 1;
      if (!noSchema) {
        ps.setString(pos++, seqKey.getSchemaName());
      }
      ps.setString(pos, seqKey.getSequenceName());
      try (ResultSet rs = ps.executeQuery()) {
        rs.next();
        if (rs.getLong(1) > 0) {
          String name = name(seqKey);
          throw conflict(name,
            "sequence " + name + " already exists: the clone local index IDs would come from"
              + " it, and a failed clone would delete it",
            "choose another target name or drop the sequence " + name);
        }
      }
    }
  }

  private static Long maxLocalIndexId(Manifest manifest, List<BackupObject> objects)
    throws BackupException {
    Long max = null;
    for (BackupObject o : objects) {
      if (isLocalIndex(o)) {
        long id;
        try {
          id = Long.parseLong(o.getViewIndexId());
        } catch (NumberFormatException e) {
          throw new BackupException(BackupErrorCode.BACKUP_CORRUPT, o.ref().getFullName(),
            "local index " + o.ref().getFullName() + " in backup " + manifest.getBackupId()
              + " has index ID " + o.getViewIndexId(),
            "use another backup", e);
        }
        max = max == null ? id : Math.max(max, id);
      }
    }
    return max;
  }

  private SequenceKey sequenceKey(NameMapper nameMapper, BackupObject table) {
    String targetPhysical = nameMapper.getClonePhysicalName(table.getPhysicalTable());
    return MetaDataUtil.getViewIndexSequenceKey(null, PNameFactory.newName(targetPhysical),
      connection.getQueryServices().getSequenceSaltBuckets(), nameMapper.isNamespaceMapped());
  }

  static void checkInClusterSnapshot(String backupId, PhysicalTableEntry e,
    SnapshotDescription found, long now) throws BackupException {
    if (found == null) {
      throw new BackupException(BackupErrorCode.BACKUP_CORRUPT, e.getSnapshot(),
        "snapshot " + e.getSnapshot() + " of " + e.getName() + " (backup " + backupId
          + ") is not in the cluster",
        "use another backup");
    }
    if (!isBackupSnapshot(e, found)) {
      throw new BackupException(BackupErrorCode.BACKUP_CORRUPT, e.getSnapshot(),
        "snapshot " + e.getSnapshot() + " in the cluster is of " + found.getTableName()
          + " taken at " + Instant.ofEpochMilli(found.getCreationTime()) + ", but backup "
          + backupId + " took it of " + e.getName() + " at " + e.getSnapshotTime(),
        "use another backup");
    }
    if (isExpired(found, now)) {
      throw SnapshotManager.expiredError(e.getSnapshot(), found.getTtl(), found.getCreationTime());
    }
  }

  static boolean isExpired(SnapshotDescription snapshot, long now) {
    return SnapshotDescriptionUtils.isExpiredSnapshot(snapshot.getTtl(), snapshot.getCreationTime(),
      now);
  }

  static boolean isBackupSnapshot(PhysicalTableEntry entry, SnapshotDescription snapshot) {
    return snapshot != null && snapshot.getTableName().equals(TableName.valueOf(entry.getName()))
      && Instant.ofEpochMilli(snapshot.getCreationTime()).toString()
        .equals(entry.getSnapshotTime());
  }

  private Map<String, SnapshotDescription> snapshotsInCluster(List<PhysicalTableEntry> snapshots)
    throws BackupException {
    Pattern names = Pattern.compile(
      snapshots.stream().map(e -> Pattern.quote(e.getSnapshot())).collect(Collectors.joining("|")));
    try {
      return admin.listSnapshots(names).stream()
        .collect(Collectors.toMap(SnapshotDescription::getName, Function.identity()));
    } catch (IOException e) {
      throw internalError("cannot list snapshots: " + e.getMessage(), e);
    }
  }

  private Path dataDir(CloneRequest r) throws BackupException {
    if (r.getBackupRootDir() == null || r.getBackupRootDir().isEmpty()) {
      throw new BackupException(BackupErrorCode.USAGE, null, "no backup root given",
        "give the directory the backup was written under");
    }
    Path dataDir = new BackupLayout(new Path(r.getBackupRootDir()), r.getBackupId()).dataDir();
    try {
      FileSystem fs = dataDir.getFileSystem(conf);
      return fs.makeQualified(dataDir);
    } catch (IOException e) {
      throw internalError("cannot open " + dataDir + ": " + e.getMessage(), e);
    }
  }

  private static boolean isLocalIndex(BackupObject o) {
    return PTable.IndexType.LOCAL.name().equals(o.getIndexType());
  }

  private static String describe(BackupObject o) {
    return o.getIndexType() == null ? "table" : o.getIndexType().toLowerCase() + " index";
  }

  private static String name(SequenceKey key) {
    return SchemaUtil.getTableName(key.getSchemaName(), key.getSequenceName());
  }

  private static String onOff(boolean on) {
    return on ? "on" : "off";
  }

  private static BackupException conflict(String objectName, String message, String nextStep) {
    return new BackupException(BackupErrorCode.CONFLICT, objectName, message, nextStep);
  }

  private static BackupException internalError(String message, Throwable cause) {
    return new BackupException(BackupErrorCode.INTERNAL, null, message,
      "check the cluster is reachable then plan again", cause);
  }
}
