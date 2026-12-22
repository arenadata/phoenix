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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotDisabledException;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.RestoreSession;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.restore.planner.HBaseStorageState;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.verify.TableVerifier;
import org.apache.phoenix.backup.verify.VerifyReport;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Puts the table back to its state before the restore. It can run again after a failure or a killed
 * process: {@link TableSwitcher} repeats the work from the beginning.
 */
class RestoreRollback {

  private static final Logger LOG = LoggerFactory.getLogger(RestoreRollback.class);

  private final PhoenixConnection connection;
  private final Configuration conf;
  private final Admin admin;
  private final RestoreContext context;
  private final RestorePlan restorePlan;
  private final RestoreSession restoreSession;
  private final RestoreTableLock tableLock;
  private final SnapshotComparator snapshotComparator;
  private final DefinitionComparator definitionComparator;
  private final SafetyBackupManager safetyBackupManager;
  private final TableOwnerChecker tableOwnerChecker;
  private final TableSwitcher tableSwitcher;

  RestoreRollback(RestoreContext context, RestoreSession restoreSession,
    TableOwnerChecker tableOwnerChecker) {
    this.connection = context.getConnection();
    this.conf = context.getConf();
    this.admin = context.getAdmin();
    this.context = context;
    this.restorePlan = context.getPlan();
    this.tableLock = context.getTableLock();
    this.snapshotComparator = context.getSnapshotComparator();
    this.definitionComparator = new DefinitionComparator(connection, admin);
    this.safetyBackupManager = new SafetyBackupManager(context);
    this.restoreSession = restoreSession;
    this.tableOwnerChecker = tableOwnerChecker;
    this.tableSwitcher = new TableSwitcher(context, restoreSession, tableOwnerChecker);
  }

  /** The restore has changed the table, or still can. Otherwise it's enough to turn it on */
  boolean isTableSwitchNeeded() throws IOException, SQLException, BackupException {
    if (restoreSession.getJournal().isPreviouslyAbsent()) {
      return tableOwnerChecker.hasCreatedTable();
    }
    if (!tableOwnerChecker.isOriginalTableInPhoenix()) {
      return true;
    }
    // Phoenix may still work on the request of a killed or failed process to remove the definition.
    // It refuses that request once the definition is newer, so the rollback registers the table
    // again. If a client has altered the table, it's already newer
    return restoreSession.getJournal().isPhoenixDefRemovalStarted()
      && tableOwnerChecker.isPhoenixDefUnchanged();
  }

  /** Brings back online the tables that this restore took offline and didn't change */
  void reopen() throws IOException, SQLException {
    if (!restoreSession.getJournal().isStarted(RestorePhase.SAFETY_BACKUP)) {
      return;
    }
    IOException failure = null;
    for (String name : restorePlan.getOfflineTables()) {
      try {
        if (isDropped(name)) {
          LOG.info("{} was dropped during the restore", name);
          continue;
        }
        reopen(TableName.valueOf(name), restorePlan.getHBaseStates().get(name));
      } catch (IOException e) {
        // Try to reopen the other tables too
        if (failure == null) {
          failure = e;
        } else {
          failure.addSuppressed(e);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  private boolean isDropped(String hbaseTable) throws IOException, SQLException {
    // DROP TABLE and DROP INDEX also delete the HBase table, so there is nothing to turn on
    if (admin.tableExists(TableName.valueOf(hbaseTable))) {
      return false;
    }
    PTable table = TableLookup.lookupNoCache(connection, restorePlan.getTable());
    if (table == null) {
      return true;
    }
    Stream<PTable> objects = Stream.concat(Stream.of(table), table.getIndexes().stream());
    return objects.noneMatch(o -> o.getPhysicalName().getString().equals(hbaseTable));
  }

  private void reopen(TableName table, HBaseStorageState original) throws IOException {
    if (!original.isEnabled()) {
      return;
    }
    if (!admin.tableExists(table)) {
      throw new IOException("HBase table " + table + " doesn't exist any more");
    }
    // It can be online if the restore stopped before, or HBase has split a region since planning
    boolean isOnline = admin.isTableEnabled(table);
    if (!isOnline && !original.getRegions().equals(HBaseStorageState.readRegions(admin, table))) {
      throw new IOException("the regions of HBase table " + table + " changed since the restore was"
        + " planned, so it stays offline. Check its data, then enable it in the HBase shell");
    }
    try {
      admin.enableTable(table);
    } catch (TableNotDisabledException e) {
      LOG.debug("{} is already online", table);
    }
  }

  void run(@Nullable TableBackup safety) throws IOException, SQLException, BackupException {
    if (restoreSession.getJournal().getRollbackVerification() == null) {
      VerificationResult result = safety == null ? removeTable() : restoreOriginalTable(safety);
      restoreSession.recordRollbackVerification(result);
    }
    release();
  }

  private VerificationResult removeTable() throws IOException, SQLException, BackupException {
    tableSwitcher.removeTable();
    if (!restorePlan.isLocalIndexSequencePresent()) {
      new LocalIndexSequence(connection).drop(context.getTable(), context.isNamespaceMapped());
    }
    return VerificationResult.nothingToVerify(Collections.emptyList());
  }

  /** Replaces the table with the one from the safety backup and checks that all its data is back */
  private VerificationResult restoreOriginalTable(TableBackup safety)
    throws IOException, SQLException, BackupException {
    try {
      safetyBackupManager.checkSnapshots(safety);
      tableSwitcher.switchTo(safety, safety);
      definitionComparator.compare(safety);
      for (Map.Entry<String, String> entry : safety.getSnapshots().entrySet()) {
        snapshotComparator.compare(entry.getKey(), entry.getValue());
      }
      return verify();
    } catch (Throwable t) {
      takeOffline(t);
      throw t;
    }
  }

  private void takeOffline(Throwable t) {
    for (String name : restorePlan.getHBaseStates().keySet()) {
      TableName table = TableName.valueOf(name);
      try {
        // A table that this restore didn't lock may belong to someone else
        if (admin.tableExists(table) && admin.isTableEnabled(table) && tableLock.isLocked(table)) {
          admin.disableTable(table);
        }
      } catch (IOException e) {
        t.addSuppressed(e);
      }
    }
  }

  /**
   * Checks row counts and indexes after the rollback. All data is already compared with the safety
   * backup, so a problem here is only a warning.
   */
  private VerificationResult verify() {
    VerifyReport report = new VerifyReport();
    List<String> warnings = new ArrayList<>();
    try {
      report = new TableVerifier(connection, conf)
        .verifyCopy(SchemaUtil.getEscapedFullTableName(restorePlan.getTable()));
      warnings.addAll(report.warnings());
      warnings.addAll(report.errors());
    } catch (Throwable t) {
      warnings.add("the table is back, but its rows and indexes weren't checked: "
        + BackupException.messageOf(t));
    }
    warnings.forEach(w -> LOG.warn("Rollback of {}: {}", restorePlan.getTable(), w));
    return VerificationResult.passed(report, warnings);
  }

  private void release() throws IOException {
    for (String name : restorePlan.getOfflineTables()) {
      TableName table = TableName.valueOf(name);
      boolean wasOffline = !restorePlan.getHBaseStates().get(name).isEnabled();
      if (
        wasOffline && admin.tableExists(table) && tableLock.isLocked(table)
          && admin.isTableEnabled(table)
      ) {
        admin.disableTable(table);
      }
    }
    tableLock.unlockTables(restorePlan.getOfflineTables(),
      restorePlan.getPhoenixStates().get(restorePlan.getTable()).getPhysicalTable());
  }
}
