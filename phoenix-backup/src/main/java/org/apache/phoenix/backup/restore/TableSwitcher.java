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
import java.io.InterruptedIOException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;
import org.apache.hadoop.hbase.TableExistsException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotEnabledException;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.snapshot.RestoreSnapshotException;
import org.apache.phoenix.backup.catalog.LiveCatalogReader;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.restore.planner.HBaseStorageState;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Puts a saved table in place of the current one: its data in HBase and its definition in Phoenix.
 * A restore puts the backup in place, a rollback puts the safety backup back.
 * <p>
 * It never needs to know how far an earlier attempt got. If the process died at any point, the same
 * call starts from the beginning and gives the same result, and so does a call with the other saved
 * table. The table is offline or read-only all this time, so no rows can get lost.
 */
class TableSwitcher {

  private static final Logger LOG = LoggerFactory.getLogger(TableSwitcher.class);
  private static final Duration HBASE_WAIT_TIMEOUT = Duration.ofMinutes(10);
  private static final Duration RETRY_DELAY = Duration.ofSeconds(5);
  private static final String NEXT_STEP = "check who changed the table and the restore status";

  private final RestoreContext context;
  private final PhoenixConnection connection;
  private final Admin admin;
  private final RestorePlan plan;
  private final String token;
  private final RestoreTableLock tableLock;
  private final SnapshotComparator snapshotComparator;
  private final TableOwnerChecker owners;
  private final RestoreSession session;
  private final BiConsumer<SwitchStep, String> beforeStep;

  TableSwitcher(RestoreContext context, RestoreSession session, TableOwnerChecker owners) {
    this(context, session, owners, (step, name) -> {
    });
  }

  TableSwitcher(RestoreContext context, RestoreSession session, TableOwnerChecker owners,
    BiConsumer<SwitchStep, String> beforeStep) {
    this.context = context;
    this.connection = context.getConnection();
    this.admin = context.getAdmin();
    this.plan = context.getPlan();
    this.token = context.getToken();
    this.tableLock = context.getTableLock();
    this.snapshotComparator = context.getSnapshotComparator();
    this.owners = owners;
    this.session = session;
    this.beforeStep = beforeStep;
  }

  /**
   * Leaves the table online, but read-only.
   * @param target what to put in place: the backup or the safety backup
   * @param safety null if there was no table before the restore
   */
  void switchTo(TableBackup target, @Nullable TableBackup safety)
    throws IOException, SQLException, BackupException {
    removeCurrent(safety);
    for (String name : plan.getHBaseStates().keySet()) {
      if (target.getSnapshots().containsKey(name)) {
        restoreData(name, target, safety);
      } else {
        deleteTable(name, safety);
      }
    }
    register(target);
    advanceSequence(target, safety);
    open(target);
  }

  /** Rollback of a restore that had no table to replace: removes everything that it created */
  void removeTable() throws IOException, SQLException, BackupException {
    removeCurrent(null);
    for (String name : plan.getHBaseStates().keySet()) {
      deleteTable(name, null);
    }
  }

  /** Takes the HBase tables offline and removes the definition */
  private void removeCurrent(TableBackup safety)
    throws IOException, SQLException, BackupException {
    checkSafety(safety);
    PTable current = owners.checkCanBeReplaced(safety);
    checkNoWrites(current);
    for (String name : plan.getHBaseStates().keySet()) {
      takeOffline(name, safety);
    }
    if (current != null) {
      session.beginPhoenixDefRemoval(countersOf(current));
      beforeStep.accept(SwitchStep.REMOVE_DEFINITION, plan.getTable());
      new PhoenixMetadataRemover(connection).remove(TableLookup.refOf(current),
        current.getTimeStamp());
    }
  }

  /** Version and column counters of the table and its indexes, see {@link PhoenixCounterUpdater} */
  private Map<String, Long> countersOf(PTable current) throws IOException, BackupException {
    LiveCatalogReader catalogReader = new LiveCatalogReader(connection, admin);
    Map<String, Long> counters = new TreeMap<>();
    List<PTable> objects = new ArrayList<>(current.getIndexes());
    objects.add(current);
    for (PTable object : objects) {
      ObjectRef ref = TableLookup.refOf(object);
      counters.putAll(PhoenixCounterUpdater.countersOf(ref, catalogReader.rowsOf(ref)));
    }
    return counters;
  }

  /**
   * The data of every table that is going to be replaced or deleted must be in the safety backup
   */
  private void checkSafety(TableBackup safety) throws BackupException {
    for (Map.Entry<String, HBaseStorageState> entry : plan.getHBaseStates().entrySet()) {
      boolean isSaved = safety != null && safety.getSnapshots().containsKey(entry.getKey());
      if (entry.getValue().isPresent() && !isSaved) {
        throw BackupException.conflictError(entry.getKey(),
          "HBase table is not in the safety backup, its data would be lost", NEXT_STEP);
      }
    }
  }

  /** Clients can write only to a table that is registered, online and not locked by the restore */
  private void checkNoWrites(PTable current) throws IOException, BackupException {
    if (current == null) {
      return;
    }
    TableName table = TableName.valueOf(current.getPhysicalName().getBytes());
    boolean isOnline = admin.tableExists(table) && admin.isTableEnabled(table);
    if (isOnline && !tableLock.isLocked(table)) {
      throw BackupException.conflictError(plan.getTable(),
        "table accepts writes, and its new rows are not in the safety backup", NEXT_STEP);
    }
  }

  private void takeOffline(String name, TableBackup safety) throws IOException, BackupException {
    TableName table = TableName.valueOf(name);
    if (admin.tableExists(table)) {
      owners.checkHBaseTable(name, safety);
      disable(table);
    }
  }

  /** Also waits until HBase has finished the earlier requests for the table */
  private void disable(TableName table) throws IOException {
    if (admin.isTableEnabled(table)) {
      beforeStep.accept(SwitchStep.DISABLE, table.getNameAsString());
    }
    try {
      admin.disableTable(table);
    } catch (TableNotEnabledException e) {
      LOG.debug("{} is already offline", table);
    }
    if (!admin.isTableDisabled(table)) {
      throw new IOException("HBase did not disable " + table);
    }
  }

  private void restoreData(String name, TableBackup target, TableBackup safety)
    throws IOException, BackupException {
    TableName table = TableName.valueOf(name);
    String snapshot = target.getSnapshots().get(name);
    beforeStep.accept(SwitchStep.RESTORE_DATA, name);
    boolean isCreated = !admin.tableExists(table) && createTable(table, snapshot);
    if (!isCreated) {
      owners.checkHBaseTable(name, safety);
    }
    // HBase turns a new table on. Keep it off until its definition is back in Phoenix
    disable(table);
    if (!isCreated) {
      callWithRetry(() -> admin.restoreSnapshot(snapshot, false));
    }
    boolean isFromSnapshot = snapshotComparator.snapshotRegions(snapshot)
      .equals(HBaseStorageState.readRegions(admin, table));
    if (!isFromSnapshot) {
      throw BackupException.conflictError(name, "another HBase table replaced it during restore",
        NEXT_STEP);
    }
    // Before the table is in Phoenix again, so that no other restore or backup takes it for ready
    tableLock.lockTable(table);
  }

  /** Returns false if the table has appeared meanwhile */
  private boolean createTable(TableName table, String snapshot) throws IOException {
    try {
      callWithRetry(() -> admin.cloneSnapshot(snapshot, table));
      return true;
    } catch (TableExistsException e) {
      LOG.info("{} has appeared meanwhile, checking whose it is", table);
      return false;
    }
  }

  private void deleteTable(String name, TableBackup safety) throws IOException, BackupException {
    TableName table = TableName.valueOf(name);
    if (!admin.tableExists(table)) {
      return;
    }
    beforeStep.accept(SwitchStep.DELETE_TABLE, name);
    owners.checkHBaseTable(name, safety);
    admin.deleteTable(table);
  }

  private void register(TableBackup target) throws SQLException, BackupException {
    PhoenixTableRegistrar registrar =
        new PhoenixTableRegistrar(connection, plan, token, session.getJournal().getCounters());
    for (BackupObject object : target.getObjects()) {
      beforeStep.accept(SwitchStep.REGISTER, object.ref().getFullName());
      registrar.register(object, target.getRows());
    }
  }

  private void advanceSequence(TableBackup target, TableBackup safety) throws SQLException {
    long highest = target.highestLocalIndexId();
    if (safety != null) {
      highest = Math.max(highest, safety.highestLocalIndexId());
    }
    beforeStep.accept(SwitchStep.ADVANCE_SEQUENCE, plan.getTable());
    new LocalIndexSequence(connection).advance(context.getTable(), context.isNamespaceMapped(),
        highest);
  }

  /** Indexes first: once clients can read the table, its indexes must be there */
  private void open(TableBackup target) throws IOException {
    String base = context.getHBaseTable();
    List<String> names = new ArrayList<>(target.getSnapshots().keySet());
    names.remove(base);
    names.add(base);
    for (String name : names) {
      beforeStep.accept(SwitchStep.OPEN, name);
      admin.enableTable(TableName.valueOf(name));
    }
  }

  /**
   * Asks HBase to restore or clone a snapshot, and tries again if HBase refuses, until the timeout.
   * After a crash, HBase can still be working on the request of the earlier process, and refuses
   * other requests for the table until it's done.
   */
  static void callWithRetry(SnapshotRequest request) throws IOException {
    long timeout = System.currentTimeMillis() + HBASE_WAIT_TIMEOUT.toMillis();
    while (true) {
      try {
        request.send();
        return;
      } catch (RestoreSnapshotException e) {
        if (System.currentTimeMillis() > timeout) {
          throw e;
        }
        LOG.warn("HBase refused the snapshot request, trying again", e);
      }
      try {
        Thread.sleep(RETRY_DELAY.toMillis());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("interrupted while HBase restores a snapshot");
      }
    }
  }

  interface SnapshotRequest {
    void send() throws IOException;
  }
}
