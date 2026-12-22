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
package org.apache.phoenix.backup.restore.planner;

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.DATA_TABLE_NAME;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.PHYSICAL_TABLE_NAME;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_SEQ_NUM;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_TYPE;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.catalog.CellsFile;
import org.apache.phoenix.backup.catalog.LocalIndexIds;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.restore.BackupCompatibility;
import org.apache.phoenix.backup.restore.BackupSnapshotChecker;
import org.apache.phoenix.backup.restore.SavedSystemCatalogRows;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.util.SchemaUtil;

import org.apache.phoenix.thirdparty.com.google.common.hash.Hashing;

/**
 * Compares one backed-up table and its index set with the destination. All operations are reads.
 */
public class RestorePlanner {

  private final PhoenixConnection connection;
  private final Configuration conf;

  public RestorePlanner(PhoenixConnection connection, Configuration conf) {
    this.connection = connection;
    this.conf = conf;
  }

  public RestorePlan plan(RestoreRequest request)
    throws IOException, SQLException, BackupException {
    FileSystem fs = request.getLayout().backupDir().getFileSystem(conf);
    Manifest manifest = ManifestIO.read(fs, request.getLayout().manifest());
    checkCompatibility(request, manifest);
    validateManifestObjects(manifest);
    List<BackupObject> tableAndIndexes = selectTableAndIndexes(request, manifest);
    List<Cell> savedRows =
      CellsFile.readChecked(fs, request.getLayout(), manifest, "use another backup");
    boolean namespaceMapped = manifest.getSource().isNamespaceMapping();
    rejectAliases(tableAndIndexes, savedRows, namespaceMapped);
    // Only its checks matter here, the restore prepares the rows again
    prepareCatalog(tableAndIndexes, savedRows, namespaceMapped);
    try (Admin admin = connection.getQueryServices().getAdmin()) {
      List<PhysicalTableEntry> snapshots =
        BackupSnapshotChecker.snapshots(manifest, tableAndIndexes);
      BackupCompatibility.checkNamespacesExist(admin,
        snapshots.stream().map(PhysicalTableEntry::getName).collect(Collectors.toList()));
      String clusterId = BackupCompatibility.clusterId(admin);
      boolean sameCluster = BackupCompatibility.isSameCluster(manifest, clusterId);
      List<PhysicalTableEntry> imports =
        new BackupSnapshotChecker(admin, conf).requireSnapshotImport(manifest, snapshots,
          fs.makeQualified(request.getLayout().dataDir()), sameCluster);
      RestorePlan plan = new RestorePlan(request, clusterId, manifestChecksum(manifest));
      new LiveTableChecker(connection, admin, manifest, tableAndIndexes, savedRows, plan)
        .checkLiveTable();
      if (!plan.hasConflicts()) {
        describe(plan, snapshots, imports);
      }
      return plan;
    }
  }

  private static void rejectAliases(List<BackupObject> tableAndIndexes, List<Cell> savedRows,
    boolean namespaceMapped) throws BackupException {
    for (BackupObject object : tableAndIndexes) {
      ObjectRef ref = object.ref();
      String otherHBaseTable = otherHBaseTable(ref, savedRows, namespaceMapped);
      if (otherHBaseTable != null) {
        throw new BackupException(
          BackupErrorCode.UNSUPPORTED_OBJECT, ref.getFullName(), "restore can't replace " + ref
            + ", because its data is in HBase table " + otherHBaseTable,
          "clone the backup to a new table instead");
      }
    }
  }

  /**
   * Returns the HBase table that keeps the object's data if it has another name than the object,
   * e.g. after a transform, or null. Restore and rollback can't register such an object: Phoenix
   * would create a new empty HBase table with the object's own name.
   */
  static String otherHBaseTable(ObjectRef ref, List<Cell> cells, boolean namespaceMapped) {
    byte[] hbaseName = CatalogRows.headerBytes(cells, ref, PHYSICAL_TABLE_NAME);
    if (hbaseName == null || Bytes.toString(hbaseName).equals(ref.getName())) {
      return null;
    }
    return SchemaUtil
      .getPhysicalHBaseTableName(ref.getSchema(), Bytes.toString(hbaseName), namespaceMapped)
      .getString();
  }

  private void checkCompatibility(RestoreRequest request, Manifest manifest)
    throws BackupException, SQLException {
    if (!request.getBackupId().equals(manifest.getBackupId())) {
      throw BackupException.corruptError(request.getBackupId(),
        "manifest has another backup ID, " + manifest.getBackupId());
    }
    BackupCompatibility.check(manifest, connection);
  }

  /** Returns the requested table, always first, and its indexes */
  public static List<BackupObject> selectTableAndIndexes(RestoreRequest request, Manifest manifest)
    throws BackupException {
    BackupObject table = manifest.getObjects().stream()
      .filter(object -> object.getType() == ObjectKind.TABLE
        && object.getTenantId() == null && object.ref().getFullName().equals(request.getTable()))
      .findFirst()
      .orElseThrow(() -> new BackupException(BackupErrorCode.USAGE, request.getTable(),
        "backup " + request.getBackupId() + " has no table " + request.getTable(),
        "select a table listed by describe"));
    Stream<BackupObject> indexes = manifest.getObjects().stream()
      .filter(object -> Objects.equals(object.getParentId(), table.getId()));
    return Stream.concat(Stream.of(table), indexes).collect(Collectors.toList());
  }

  private static void validateManifestObjects(Manifest manifest) throws BackupException {
    Set<Integer> ids = new HashSet<>();
    Set<ObjectRef> names = new HashSet<>();
    for (BackupObject object : manifest.getObjects()) {
      if (
        !ids.add(object.getId()) || !names.add(object.ref()) || object.getPhysicalTable() == null
      ) {
        throw BackupException.corruptError(object.getName(),
          "duplicate object identity or missing physical table");
      }
    }
  }

  public static SavedSystemCatalogRows prepareCatalog(List<BackupObject> tableAndIndexes,
    List<Cell> cells, boolean namespaceMapped) throws BackupException {
    BackupObject root = tableAndIndexes.get(0);
    Set<Long> ids = new HashSet<>();
    for (BackupObject o : tableAndIndexes) {
      LocalIndexIds.check(o, cells, ids);
      PTableType type = o == root ? PTableType.TABLE : PTableType.INDEX;
      if (
        !Bytes.equals(CatalogRows.headerBytes(cells, o.ref(), TABLE_TYPE),
          Bytes.toBytes(type.getSerializedValue()))
          || !Objects.equals(CatalogRows.headerLong(cells, o.ref(), TABLE_SEQ_NUM),
            o.getTableSeqNum())
      ) {
        throw BackupException.corruptError(o.getName(), "missing or inconsistent catalog header");
      }
      byte[] alias = CatalogRows.headerBytes(cells, o.ref(), PHYSICAL_TABLE_NAME);
      String physical = SchemaUtil.getPhysicalHBaseTableName(o.getSchema(),
        alias == null ? o.getName() : Bytes.toString(alias), namespaceMapped).getString();
      if (o != root) {
        if (!Objects.equals(o.getSchema(), root.getSchema())) {
          throw BackupException.corruptError(o.getName(), "inconsistent saved index schema");
        }
        if (o.isLocalIndex()) {
          physical = root.getPhysicalTable();
        }
      }
      if (!physical.equals(o.getPhysicalTable())) {
        throw BackupException.corruptError(o.getName(),
          "physical table disagrees with catalog definition");
      }
      if (o != root) {
        if (
          !Bytes.equals(CatalogRows.headerBytes(cells, o.ref(), DATA_TABLE_NAME),
            Bytes.toBytes(root.getName()))
        ) {
          throw BackupException.corruptError(o.getName(), "incorrect index parent");
        }
      }
    }
    return SavedSystemCatalogRows.prepare(tableAndIndexes, cells);
  }

  static void describe(RestorePlan plan, List<PhysicalTableEntry> snapshots,
    List<PhysicalTableEntry> imports) {
    snapshots.forEach(entry -> plan.recordSnapshot(entry.getName(), entry.getSnapshot()));
    imports.forEach(entry -> plan.recordImport(entry.getName()));
    String table = plan.getTable();
    boolean isTablePresent = plan.getPhoenixStates().get(table).isPresent();

    StringJoiner prepare = new StringJoiner(". ");
    if (!imports.isEmpty()) {
      prepare.add("Import exported snapshots of " + names(plan.getImports()));
    }
    prepare.add("Check that the snapshots are readable");
    prepare.add("Pause DDL and writes to " + table + " until the restore ends");
    plan.add(RestorePhase.PREPARE, prepare.toString());

    if (isTablePresent) {
      plan.add(RestorePhase.SAFETY_BACKUP,
        "Take offline and save in a safety backup: " + names(plan.getOfflineTables()));
    }

    StringJoiner change = new StringJoiner(". ");
    change.add((isTablePresent ? "Replace " : "Create ") + table + " from the backup");
    change.add("Restore HBase tables from snapshots: " + names(plan.getSnapshots().keySet()));
    if (plan.getNewIndexPolicy() == NewIndexPolicy.DROP) {
      plan.getPostBackupIndexes().forEach(index -> change.add("Remove new index " + index));
    }
    plan.add(RestorePhase.SWITCH, change.toString());

    plan.add(RestorePhase.VERIFY, "Compare cells with the snapshots, check row counts and indexes");

    plan.add(RestorePhase.RELEASE, "Allow writes, then delete imported snapshots");
  }

  private static String names(Set<String> names) {
    return String.join(", ", names);
  }

  public static String manifestChecksum(Manifest image) throws IOException {
    return Hashing.sha256().hashBytes(new ObjectMapper().writeValueAsBytes(image)).toString();
  }
}
