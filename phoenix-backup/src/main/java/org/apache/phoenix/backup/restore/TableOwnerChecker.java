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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.catalog.LiveCatalogReader;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.restore.planner.HBaseStorageState;
import org.apache.phoenix.backup.restore.planner.PhoenixCatalogState;
import org.apache.phoenix.backup.restore.planner.RestoreConflictChecker;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestoreRequest;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Checks that the tables which a restore is going to replace are still its own. A restore takes no
 * lock, so another session can alter, drop or create a table with the same name at any time, and
 * that table must not be lost.
 * <p>
 * How a table is recognized:
 * <ul>
 * <li>A definition in Phoenix is the original one if it is the same as in the plan. It is written
 * by this restore if it has the token of the restore and still the version that the restore gave
 * it.</li>
 * <li>An HBase table has regions of the original table or of the snapshots that the restore puts
 * into it. Every new HBase table gets regions with other names.</li>
 * <li>An HBase table that a restore has replaced also has its mark, see {@link RestoreTableLock}. A
 * table with the mark of another restore is never replaced.</li>
 * </ul>
 */
class TableOwnerChecker {

  private static final Logger LOG = LoggerFactory.getLogger(TableOwnerChecker.class);
  private static final String NEXT_STEP = "check who changed it, then repeat the restore";

  private final PhoenixConnection connection;
  private final Admin admin;
  private final RestoreRequest request;
  private final RestorePlan plan;
  private final ObjectRef tableRef;
  private final Map<String, String> backupSnapshots;
  private final RestoreSession session;
  private final RestoreTableLock tableLock;
  private final SnapshotComparator snapshotComparator;
  private final RestoreConflictChecker conflictChecker;
  private final LiveCatalogReader catalogReader;

  TableOwnerChecker(RestoreContext context, RestoreSession session) {
    this.connection = context.getConnection();
    this.admin = context.getAdmin();
    this.request = context.getRequest();
    this.plan = context.getPlan();
    this.tableRef = context.getTable();
    this.backupSnapshots = context.getBackupSnapshots();
    this.session = session;
    this.tableLock = context.getTableLock();
    this.snapshotComparator = context.getSnapshotComparator();
    this.conflictChecker = new RestoreConflictChecker(connection, admin);
    this.catalogReader = new LiveCatalogReader(connection, admin);
  }

  /**
   * Nothing has changed since the restore was planned. The only difference can be that the restore
   * has already taken the HBase tables offline.
   */
  void checkUnchanged() throws IOException, SQLException, BackupException {
    for (Map.Entry<String, PhoenixCatalogState> entry : plan.getPhoenixStates().entrySet()) {
      PTable current = TableLookup.lookupNoCache(connection, entry.getKey());
      boolean isSame =
        current == null ? !entry.getValue().isPresent() : isOriginal(current, entry.getValue());
      if (!isSame) {
        throw BackupException.conflictError(entry.getKey(),
          "Phoenix definition changed since planning", NEXT_STEP);
      }
    }
    for (String name : plan.getHBaseStates().keySet()) {
      checkHBaseUnchanged(name);
    }
  }

  boolean isUntouched() throws IOException, SQLException {
    try {
      checkUnchanged();
      return true;
    } catch (BackupException e) {
      LOG.info("The restore can't just turn {} on again: {}", plan.getTable(), e.getReason());
      return false;
    }
  }

  /** Nobody has taken a table offline since planning. Only call before the restore does it */
  void checkOnline() throws IOException, BackupException {
    for (String name : plan.getOfflineTables()) {
      boolean isPlannedOnline = plan.getHBaseStates().get(name).isEnabled();
      if (isPlannedOnline && !admin.isTableEnabled(TableName.valueOf(name))) {
        throw BackupException.conflictError(name, "HBase table went offline since planning",
          NEXT_STEP);
      }
    }
  }

  void checkHBaseUnchanged(String name) throws IOException, BackupException {
    if (!isUnchanged(TableName.valueOf(name), plan.getHBaseStates().get(name))) {
      throw BackupException.conflictError(name, "HBase table changed since planning", NEXT_STEP);
    }
  }

  /**
   * The restore hasn't removed the definition of the table yet, although a client may have altered
   * it. ALTER TABLE leaves most of the old catalog rows in place, and the removal deletes them all.
   */
  boolean isOriginalTableInPhoenix() throws IOException {
    PhoenixCatalogState planned = plan.getPhoenixStates().get(plan.getTable());
    if (!planned.isPresent()) {
      return false;
    }
    return catalogReader.rowsOf(tableRef).stream()
      .anyMatch(cell -> cell.getTimestamp() <= planned.getCatalogTimestamp());
  }

  boolean isPhoenixDefUnchanged() throws SQLException {
    PTable current = TableLookup.lookupNoCache(connection, plan.getTable());
    return current != null && isOriginal(current, plan.getPhoenixStates().get(plan.getTable()));
  }

  private boolean isUnchanged(TableName table, HBaseStorageState planned) throws IOException {
    if (!planned.isPresent() || !admin.tableExists(table)) {
      return !planned.isPresent() && !admin.tableExists(table);
    }
    boolean isInPlannedState = planned.isEnabled() || admin.isTableDisabled(table);
    return isInPlannedState
      && planned.getRegions().equals(HBaseStorageState.readRegions(admin, table));
  }

  /**
   * Every table and index at a planned name is the original one or was written by this restore, so
   * it can be replaced.
   * @return the table as it is in Phoenix now, null if it isn't there
   */
  @Nullable
  PTable checkCanBeReplaced(@Nullable TableBackup safety)
    throws IOException, SQLException, BackupException {
    Map<String, PTable> tablesToReplace = findTablesToReplace();
    PTable table = tablesToReplace.get(plan.getTable());
    RestorePlan conflicts = new RestorePlan(request, plan.getClusterId());
    Set<ObjectRef> objectsToReplace = new HashSet<>();
    for (PTable current : tablesToReplace.values()) {
      objectsToReplace.add(TableLookup.refOf(current));
      conflictChecker.checkTransform(current, conflicts);
    }
    if (table != null) {
      checkIndexes(table);
      conflictChecker.checkDependents(TableLookup.refOf(table), conflicts);
    }
    conflictChecker.checkOtherOwners(plan.getHBaseStates().keySet(), objectsToReplace, conflicts);
    if (conflicts.hasConflicts()) {
      throw BackupException.conflictError(plan.getTable(),
        "other objects depend on the table: " + conflicts.getConflicts(),
        "drop the listed objects if they aren't needed");
    }
    for (String name : plan.getHBaseStates().keySet()) {
      checkHBaseTable(name, safety);
    }
    return table;
  }

  /** The table and its indexes that are in Phoenix now. Fails if one of them is someone else's */
  private Map<String, PTable> findTablesToReplace()
    throws IOException, SQLException, BackupException {
    Map<String, PTable> tables = new TreeMap<>();
    for (Map.Entry<String, PhoenixCatalogState> entry : plan.getPhoenixStates().entrySet()) {
      String name = entry.getKey();
      PTable current = TableLookup.lookupNoCache(connection, name);
      if (current == null) {
        continue;
      }
      boolean isKnownTable = isOriginal(current, entry.getValue()) || isWrittenByRestore(current);
      boolean isHBaseTableInPlan =
        plan.getHBaseStates().containsKey(current.getPhysicalName().getString());
      boolean canBeReplaced = isKnownTable && isHBaseTableInPlan;
      if (!canBeReplaced) {
        throw changedBySomeoneElseError("Phoenix table", name);
      }
      tables.put(name, current);
    }
    return tables;
  }

  /** Removing the definition of the table would also remove an index that the plan doesn't know */
  private void checkIndexes(PTable table) throws IOException, BackupException {
    for (PTable index : table.getIndexes()) {
      String name = index.getName().getString();
      if (!plan.getPhoenixStates().containsKey(name)) {
        throw changedBySomeoneElseError("Phoenix index", name);
      }
    }
  }

  void checkHBaseTable(String name, @Nullable TableBackup safety)
    throws IOException, BackupException {
    TableName table = TableName.valueOf(name);
    if (!admin.tableExists(table)) {
      return;
    }
    checkNoOtherRestore(table);
    // Its regions are new, but it still has the mark of this restore
    if (isRebuilt(name) && tableLock.isLocked(table)) {
      return;
    }
    Set<String> known = new HashSet<>(plan.getHBaseStates().get(name).getRegions());
    known.addAll(snapshotRegions(backupSnapshots.get(name)));
    if (safety != null) {
      known.addAll(snapshotRegions(safety.getSnapshots().get(name)));
    }
    // While HBase restores a snapshot, the table can have regions from before and after it
    if (!known.containsAll(HBaseStorageState.readRegions(admin, table))) {
      throw changedBySomeoneElseError("HBase table", name);
    }
  }

  boolean hasCreatedTable() throws IOException, SQLException {
    PTable current = TableLookup.lookupNoCache(connection, plan.getTable());
    if (current != null && isWrittenByRestore(current)) {
      return true;
    }
    for (String name : plan.getHBaseStates().keySet()) {
      TableName table = TableName.valueOf(name);
      if (admin.tableExists(table) && isCreatedByRestore(name)) {
        return true;
      }
    }
    return false;
  }

  private boolean isCreatedByRestore(String name) throws IOException {
    if (tableLock.isLocked(TableName.valueOf(name))) {
      return true;
    }
    Set<String> regions = snapshotRegions(backupSnapshots.get(name));
    return regions.isEmpty()
      || regions.containsAll(HBaseStorageState.readRegions(admin, TableName.valueOf(name)));
  }

  void checkNoOtherRestore(TableName table) throws IOException, BackupException {
    if (admin.tableExists(table) && tableLock.isLockedByAnother(table)) {
      throw BackupException.conflictError(table.getNameAsString(),
        "another restore has replaced this HBase table", "finish the other restore first");
    }
  }

  private Set<String> snapshotRegions(@Nullable String snapshot) {
    if (snapshot == null) {
      return Collections.emptySet();
    }
    try {
      return snapshotComparator.snapshotRegions(snapshot);
    } catch (IOException e) {
      // The table may still be recognized by its other regions
      LOG.warn("Cannot read the regions of snapshot {}", snapshot, e);
      return Collections.emptySet();
    }
  }

  /** Rebuilding an index empties its HBase table, which gives it new regions */
  boolean isRebuilt(String hbaseTable) {
    return session.getJournal().getRebuiltIndexes().contains(hbaseTable);
  }

  private static boolean isOriginal(PTable current, PhoenixCatalogState planned) {
    if (!planned.isPresent()) {
      return false;
    }
    boolean isSameVersion = current.getTimeStamp() == planned.getCatalogTimestamp()
      && current.getSequenceNumber() == planned.getSequence()
      && Objects.equals(current.getLastDDLTimestamp(), planned.getLastDdlTimestamp());
    return isSameVersion
      && current.getPhysicalName().getString().equals(planned.getPhysicalTable());
  }

  /** This restore, or its rollback, registered the table or index, and nobody has altered it */
  private boolean isWrittenByRestore(PTable table) throws IOException {
    ObjectRef ref = TableLookup.refOf(table);
    List<Cell> rows = catalogReader.rowsOf(ref);
    byte[] tag =
      SavedSystemCatalogRows.restoreIdTag(session.token(), table.getSequenceNumber());
    return rows.stream().anyMatch(cell -> CellUtil.matchingRows(cell, ref.catalogKey())
      && SavedSystemCatalogRows.isPhoenixRestoreIdTag(cell) && CellUtil.matchingValue(cell, tag));
  }

  private BackupException changedBySomeoneElseError(String what, String name) throws IOException {
    if (isOriginalTableInPhoenix()) {
      return BackupException.conflictError(name,
        what + " " + name + " was changed or created by someone else, and " + plan.getTable()
          + " has not been replaced yet",
        "bring the table back online with --rollback, it keeps the change");
    }
    return BackupException.conflictError(name,
      what + " " + name + " was changed or created by someone else during the restore",
      "check who did it, and drop it if it isn't needed");
  }
}
