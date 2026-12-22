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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LAST_DDL_TIMESTAMP;

import java.io.IOException;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.backup.BackupPreconditions;
import org.apache.phoenix.backup.backup.UnsupportedObjects;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.catalog.LiveCatalogReader;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.restore.BackupCompatibility;
import org.apache.phoenix.backup.restore.LocalIndexSequence;
import org.apache.phoenix.backup.restore.RestoreTableLock;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.util.MetaDataUtil;
import org.apache.phoenix.util.SchemaUtil;

/**
 * Compares a table and its indexes as they are now with their backup, and records the differences
 * and the conflicts in the plan. Used once per plan.
 */
class LiveTableChecker {

  private final LiveTableAndIndexes liveObjects = new LiveTableAndIndexes();

  private final PhoenixConnection connection;
  private final Admin admin;
  private final Manifest manifest;
  private final List<BackupObject> tableAndIndexes;
  private final List<Cell> savedRows;
  private final RestorePlan plan;
  private final RestoreConflictChecker conflictChecker;
  private final LiveCatalogReader catalogReader;
  private final PTable liveTable;

  private PhoenixTableDefinition savedPhoenixTableDef;
  private PhoenixTableDefinition livePhoenixTableDef;

  LiveTableChecker(PhoenixConnection connection, Admin admin, Manifest manifest,
    List<BackupObject> tableAndIndexes, List<Cell> savedRows, RestorePlan plan)
    throws SQLException {
    this.connection = connection;
    this.admin = admin;
    this.manifest = manifest;
    this.tableAndIndexes = tableAndIndexes;
    this.savedRows = savedRows;
    this.plan = plan;
    this.conflictChecker = new RestoreConflictChecker(connection, admin);
    this.catalogReader = new LiveCatalogReader(connection, admin);
    this.liveTable = TableLookup.lookupNoCache(connection, plan.getTable());
  }

  void checkLiveTable() throws IOException, SQLException, BackupException {
    ObjectRef tableRef = tableAndIndexes.get(0).ref();
    List<Cell> liveRows = catalogReader.rowsOf(tableRef);
    plan.recordTable(plan.getTable(), new PhoenixCatalogState(liveTable,
      CatalogRows.headerLong(liveRows, tableRef, LAST_DDL_TIMESTAMP)));
    plan.recordLocalIndexSequence(new LocalIndexSequence(connection).exists(tableRef,
      manifest.getSource().isNamespaceMapping()));
    savedPhoenixTableDef = new PhoenixTableDefinition(tableRef, savedRows);
    livePhoenixTableDef = new PhoenixTableDefinition(tableRef, liveRows);
    compareTable();
    checkRegionsCompacted();
    for (ObjectRef ref : liveObjects.getNames()) {
      checkAlias(ref, ref.equals(tableRef) ? liveRows : catalogReader.rowsOf(ref));
    }
    conflictChecker.checkDependents(tableRef, plan);

    Map<String, PTable> newIndexes = compareIndexes();
    plan.recordNewIndexes(newIndexes.keySet());
    for (PTable index : newIndexes.values()) {
      checkNewIndex(index);
    }

    Set<String> hbaseTables = new TreeSet<>(liveObjects.getOwners().keySet());
    tableAndIndexes.forEach(object -> hbaseTables.add(object.getPhysicalTable()));
    recordHBaseStates(hbaseTables);
    checkLiveHBaseTables();
    checkUnusedHBaseTables(
      conflictChecker.checkOtherOwners(hbaseTables, liveObjects.getNames(), plan));
  }

  /** The safety backup is a snapshot too, so a rollback needs the local indexes to be complete */
  private void checkRegionsCompacted() throws IOException {
    boolean hasLocalIndex = liveObjects.getIndexes().values().stream()
      .anyMatch(index -> index.getIndexType() == PTable.IndexType.LOCAL);
    if (!hasLocalIndex) {
      return;
    }
    try {
      BackupPreconditions.checkRegionsCompacted(admin.getConnection(),
        TableName.valueOf(liveTable.getPhysicalName().getBytes()));
    } catch (BackupException e) {
      plan.addConflict(e.getMessage());
    }
  }

  private void checkAlias(ObjectRef ref, List<Cell> rows) {
    String otherHBaseTable =
      RestorePlanner.otherHBaseTable(ref, rows, manifest.getSource().isNamespaceMapping());
    if (otherHBaseTable != null) {
      plan.addConflict("Restore can't replace " + ref + ", because its data is in HBase table "
        + otherHBaseTable + ". Clone the backup to a new table instead");
    }
  }

  private void compareTable() throws SQLException {
    if (liveTable == null) {
      if (!livePhoenixTableDef.isEmpty()) {
        plan.addConflict(plan.getTable() + " has live catalog rows but does not resolve");
      }
      plan.addDifference(plan.getTable() + " was dropped, recreate it");
      return;
    }
    if (liveTable.getType() != PTableType.TABLE) {
      plan.addConflict(plan.getTable() + " now belongs to a " + liveTable.getType());
      return;
    }
    liveObjects.add(liveTable);
    try {
      UnsupportedObjects.checkTable(liveTable);
      BackupPreconditions.checkTable(liveTable);
    } catch (BackupException e) {
      plan.addConflict(e.getMessage());
    }
    conflictChecker.checkTransform(liveTable, plan);
    checkRecreated();
    savedPhoenixTableDef.compareColumns(livePhoenixTableDef, plan.getTable())
      .forEach(plan::addDifference);
    savedPhoenixTableDef.compareTableProperties(livePhoenixTableDef, plan.getTable())
      .forEach(plan::addDifference);
    for (PTable index : liveTable.getIndexes()) {
      checkLiveIndex(index);
    }
  }

  private void checkRecreated() {
    if (
      BackupCompatibility.isSameCluster(manifest, plan.getClusterId())
        && savedPhoenixTableDef.isSameTable(livePhoenixTableDef)
    ) {
      return;
    }
    plan.addConflict(plan.getTable() + " was dropped and created again after the backup, or this"
      + " can't be ruled out, so it may hold other data. If you don't need it, drop it with "
      + dropTableStatement(liveTable.getPhysicalName().getString()) + " and repeat the restore."
      + " Otherwise clone the backup to a new table");
  }

  private void checkLiveIndex(PTable index) throws SQLException {
    String name = index.getName().getString();
    if (
      index.getParentName() == null || !plan.getTable().equals(index.getParentName().getString())
    ) {
      plan.addConflict(name + " has a different parent");
      return;
    }
    plan.recordTable(name, new PhoenixCatalogState(index));
    liveObjects.add(index);
    conflictChecker.checkTransform(index, plan);
    try {
      UnsupportedObjects.checkIndex(index);
      BackupPreconditions.checkIndex(index);
    } catch (BackupException e) {
      plan.addConflict(e.getMessage());
    }
  }

  /**
   * Compares the saved indexes with the live ones, and checks who uses the HBase tables of all
   * saved objects.
   * @return the live indexes that aren't in the backup, by full name
   */
  private Map<String, PTable> compareIndexes() throws IOException, SQLException {
    BackupObject table = tableAndIndexes.get(0);
    // Loop removes indexes that are in backup, the rest were created after it
    Map<String, PTable> newIndexes = new TreeMap<>(liveObjects.getIndexes());
    for (BackupObject object : tableAndIndexes) {
      PTable liveObject = liveTable;
      if (object != table) {
        liveObject = newIndexes.remove(object.ref().getFullName());
        if (liveObject == null) {
          checkMissingIndex(object.ref());
        } else {
          compareIndex(object.ref());
        }
      }
      checkHBaseTable(object, liveObject);
    }
    return newIndexes;
  }

  /** The table has no such index now. Another object may use its name */
  private void checkMissingIndex(ObjectRef index) throws SQLException {
    PTable nameOwner = TableLookup.lookupNoCache(connection, index.getFullName());
    plan.recordTable(index.getFullName(), new PhoenixCatalogState(nameOwner));
    if (nameOwner == null) {
      plan.addDifference("Restore missing index " + index);
    } else {
      plan.addConflict(index + " is already used by " + nameOwner.getType()
        + (nameOwner.getParentName() == null ? "" : " of " + nameOwner.getParentName()));
    }
  }

  private void compareIndex(ObjectRef index) throws IOException {
    PhoenixTableDefinition savedIndex = new PhoenixTableDefinition(index, savedRows);
    PhoenixTableDefinition liveIndex =
      new PhoenixTableDefinition(index, catalogReader.rowsOf(index));
    if (!savedIndex.sameIndexDefinition(liveIndex) || !savedIndex.isSameTable(liveIndex)) {
      plan.addDifference("Replace changed index " + index + " with its backup definition");
    }
  }

  /**
   * The restore replaces the HBase table of a saved object, so no other live object may use it.
   * @param liveObject the live table or index with the same name, null if there is none
   */
  private void checkHBaseTable(BackupObject savedObject, PTable liveObject) {
    ObjectRef ref = savedObject.ref();
    String hbaseTable = savedObject.getPhysicalTable();
    if (liveObject != null && !hbaseTable.equals(liveObject.getPhysicalName().getString())) {
      String change = ref + " is now stored in HBase table " + liveObject.getPhysicalName()
        + " instead of " + hbaseTable;
      // A table in another HBase table is reported by checkAlias
      plan.addConflict(liveObject == liveTable
        ? change
        : change + ", because it was created again as another kind of index. Run "
          + dropIndexStatement(liveObject) + " and repeat the restore");
    }
    Set<String> liveOwners = liveObjects.getOwners().get(hbaseTable);
    if (liveOwners == null || liveOwners.contains(ref.getFullName())) {
      return;
    }
    // A local index has no HBase table of its own, it's stored in the data table
    boolean localIndexOfTable = savedObject.isLocalIndex() && liveOwners.contains(plan.getTable());
    if (!localIndexOfTable) {
      plan.addConflict(hbaseTable + " is already used by " + liveOwners);
    }
  }

  /** The restore removes an index created after the backup, but only if the user agrees */
  private void checkNewIndex(PTable index) {
    String name = index.getName().getString();
    plan.addDifference("Index " + name + " was added since backup");
    if (plan.getNewIndexPolicy() == NewIndexPolicy.FAIL) {
      plan.addConflict(name + " was created after the backup. To drop it, use --on-new-index drop."
        + " To have it again, run CREATE INDEX after the restore");
    }
  }

  private void recordHBaseStates(Set<String> hbaseTables) throws IOException {
    for (String name : hbaseTables) {
      TableName tableName = TableName.valueOf(name);
      boolean exists = admin.tableExists(tableName);
      boolean enabled = exists && admin.isTableEnabled(tableName);
      String dataTable = null;
      if (exists) {
        TableDescriptor descriptor = admin.getDescriptor(tableName);
        dataTable = Bytes.toString(descriptor.getValue(MetaDataUtil.DATA_TABLE_NAME_PROP_BYTES));
        if (RestoreTableLock.isBeingRestored(descriptor)) {
          plan.addConflict("Another restore or clone of " + name + " isn't finished. Finish a"
            + " restore with resume, or undo it with resume --rollback. Drop the table of an"
            + " interrupted clone. Then repeat the restore");
        }
      }
      Set<String> regions =
        exists ? HBaseStorageState.readRegions(admin, tableName) : Collections.emptySet();
      plan.recordStorage(name, new HBaseStorageState(exists, enabled,
        liveObjects.getOwners().get(name), dataTable, regions));
    }
  }

  /** Decides which HBase tables of the live table and its indexes the restore takes offline */
  private void checkLiveHBaseTables() {
    for (String name : liveObjects.getOwners().keySet()) {
      HBaseStorageState state = plan.getHBaseStates().get(name);
      if (!state.isPresent()) {
        plan.addConflict("HBase table " + name + " is missing, so the current state can't be backed"
          + " up. Run " + dropTableStatement(name) + " and repeat the restore. Phoenix removes"
          + " it from the catalog, but may still report ERROR 1012 (Table undefined)");
        continue;
      }
      String dataTable = state.getDescriptorParent();
      if (dataTable == null || dataTable.equals(liveTable.getPhysicalName().getString())) {
        plan.markOffline(name);
      } else {
        plan.addConflict(name + " descriptor names a different data table " + dataTable);
      }
      if (!state.isEnabled()) {
        plan.addDifference(name + " is disabled in HBase. The restore enables it");
      }
    }
  }

  /** Advises deleting an HBase table, so it must be sure that no Phoenix table uses it */
  private void checkUnusedHBaseTables(Set<String> usedByOthers) {
    plan.getHBaseStates().forEach((name, state) -> {
      if (
        state.isPresent() && !liveObjects.getOwners().containsKey(name)
          && !usedByOthers.contains(name)
      ) {
        plan.addConflict("HBase table " + name + " exists, but no Phoenix table uses it. If a"
          + " restore of " + plan.getTable() + " was interrupted, finish it with resume. Otherwise"
          + " delete it in HBase if it isn't needed, then repeat the restore");
      }
    });
  }

  private String dropTableStatement(String physicalTable) {
    for (PTable index : liveTable.getIndexes()) {
      if (
        index.getIndexType() != PTable.IndexType.LOCAL
          && physicalTable.equals(index.getPhysicalName().getString())
      ) {
        return dropIndexStatement(index);
      }
    }
    return "DROP TABLE " + SchemaUtil.getEscapedFullTableName(liveTable.getName().getString());
  }

  private String dropIndexStatement(PTable index) {
    return "DROP INDEX " + SchemaUtil.getEscapedArgument(index.getTableName().getString()) + " ON "
      + SchemaUtil.getEscapedFullTableName(liveTable.getName().getString());
  }
}
