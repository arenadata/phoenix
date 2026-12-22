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
package org.apache.phoenix.backup.backup;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotFoundException;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.RegionReplicaUtil;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.client.SnapshotType;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.snapshot.SnapshotDoesNotExistException;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.storage.BackupIds;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Takes the HBase snapshots of one backup and removes them if any of them fails.
 */
public class SnapshotManager {

  private static final Logger LOG = LoggerFactory.getLogger(SnapshotManager.class);

  /**
   * A backup snapshots must not expire. HBase gives a snapshot without TTL the cluster default
   * (hbase.master.snapshot.ttl), so set one: 1000 years
   */
  private static final long TTL_SECONDS = TimeUnit.DAYS.toSeconds(365L * 1000);

  private final Set<String> leftBehind = new LinkedHashSet<>();

  private final Admin admin;

  private Consumer<String> afterSnapshotHook = table -> {
  };

  public SnapshotManager(Admin admin) {
    this.admin = admin;
  }

  // todo: currently for tests only
  public void setAfterSnapshotHook(Consumer<String> hook) {
    this.afterSnapshotHook = hook;
  }

  /**
   * Takes a snapshot of each table in the given order, flushing it first if it writable.
   * @param physicalTables HBase table names
   * @return one entry per table in the same order
   * @throws BackupException naming the table that failed, after the snapshots this call took are
   *                         deleted
   */
  public List<PhysicalTableEntry> snapshotAll(String backupId, List<String> physicalTables)
    throws BackupException {
    // memoize previously used snapshot names
    Set<String> used = existingSnapshots(BackupIds.SNAPSHOT_PREFIX + backupId + "_");
    List<String> requested = new ArrayList<>();
    List<PhysicalTableEntry> entries = new ArrayList<>();
    for (String pTable : physicalTables) {
      String name = BackupIds.snapshotName(backupId, pTable, used);
      // requested but not taken yet, snapshot can complete on the master after the client gave up
      requested.add(name);
      try {
        TableName table = TableName.valueOf(pTable);
        admin.snapshot(new SnapshotDescription(name, table, snapshotType(table), null, -1, -1,
          Collections.singletonMap("TTL", TTL_SECONDS)));
        // An earlier delete of this name may have failed on our side but still gone through on
        // the master, so the name was free and is reused here. It now holds this backup's own
        // snapshot, not a leftover, so it must not be reported for deletion
        leftBehind.remove(name);
        entries.add(toEntry(pTable, name, table));
        LOG.info("Took snapshot {} of {}", name, pTable);
        afterSnapshotHook.accept(pTable);
      } catch (BackupException e) {
        deleteQuietly(requested);
        throw e;
      } catch (Throwable t) {
        deleteQuietly(requested);
        throw failure(pTable, t);
      }
    }
    return entries;
  }

  /**
   * HBase can't flush a read-only table: it would retry the snapshot forever and block every other
   * change of the table. Nothing is lost without the flush, because HBase flushes table when it
   * becomes read-only.
   */
  private SnapshotType snapshotType(TableName table) throws IOException, BackupException {
    TableDescriptor descriptor = admin.getDescriptor(table);
    BackupPreconditions.checkNotBeingRestored(descriptor);
    return descriptor.isReadOnly() ? SnapshotType.SKIPFLUSH : SnapshotType.FLUSH;
  }

  public void deleteAllOf(String backupId) {
    try {
      deleteQuietly(existingSnapshots(BackupIds.SNAPSHOT_PREFIX + backupId + "_"));
    } catch (BackupException e) {
      LOG.warn("Could not list the snapshots of backup {}", backupId, e);
    }
  }

  public List<String> deleteQuietly(Collection<String> snapshotNames) {
    List<String> notDeleted = new ArrayList<>();
    for (String name : snapshotNames) {
      try {
        admin.deleteSnapshot(name);
        leftBehind.remove(name);
        LOG.info("Deleted snapshot {}", name);
      } catch (SnapshotDoesNotExistException e) {
        leftBehind.remove(name);
        LOG.debug("Snapshot {} does not exist, nothing was deleted", name);
      } catch (IOException | RuntimeException e) {
        LOG.warn("Could not delete snapshot {}", name, e);
        notDeleted.add(name);
        leftBehind.add(name);
      }
    }
    return notDeleted;
  }

  /** Returns null if there is no such snapshot */
  @Nullable
  public static SnapshotDescription find(Admin admin, String name) throws IOException {
    return admin.listSnapshots(Pattern.compile(Pattern.quote(name))).stream().findFirst()
      .orElse(null);
  }

  public List<String> getLeftBehind() {
    return new ArrayList<>(leftBehind);
  }

  /** Adds the snapshots left behind items, with the commands that delete them */
  public BackupException withLeftBehind(BackupException failure) {
    if (leftBehind.isEmpty()) {
      return failure;
    }
    String snapshots = leftBehind.stream()
      .map(name -> "snapshot " + name + " could not be deleted and keeps its HFiles")
      .collect(Collectors.joining(", "));
    String commands = leftBehind.stream().map(name -> "delete_snapshot '" + name + "'")
      .collect(Collectors.joining(", "));
    String nextStep = (failure.getNextStep() == null ? "" : failure.getNextStep() + ", then ")
      + "run " + commands + " in the HBase shell";
    return new BackupException(failure.getCode(), failure.getObjectName(),
      failure.getReason() + ", " + snapshots, nextStep, failure);
  }

  public static List<String> notDeletedWarnings(Collection<String> snapshotNames) {
    return snapshotNames.stream()
      .map(name -> "snapshot " + name + " could not be deleted and keeps its HFiles:"
        + " delete it in the HBase shell with delete_snapshot '" + name + "'")
      .collect(Collectors.toList());
  }

  private Set<String> existingSnapshots(String prefix) throws BackupException {
    try {
      return admin.listSnapshots(Pattern.compile(Pattern.quote(prefix) + ".*")).stream()
        .map(SnapshotDescription::getName).collect(Collectors.toSet());
    } catch (IOException e) {
      throw new BackupException(BackupErrorCode.INTERNAL, null,
        "cannot list snapshots: " + e.getMessage(), "check that HBase is available, then retry", e);
    }
  }

  private PhysicalTableEntry toEntry(String physical, String name, TableName table)
    throws IOException {
    PhysicalTableEntry entry = new PhysicalTableEntry();
    entry.setName(physical);
    entry.setSnapshot(name);
    entry.setSnapshotTime(Instant.ofEpochMilli(creationTime(name)).toString());
    entry.setRegions(countRegions(table));
    return entry;
  }

  private long creationTime(String name) throws IOException {
    return Objects
      .requireNonNull(find(admin, name), "snapshot " + name + " is not listed after it was taken")
      .getCreationTime();
  }

  private int countRegions(TableName table) throws IOException {
    return (int) admin.getRegions(table).stream()
      .filter(region -> RegionReplicaUtil.isDefaultReplica(region) && !region.isSplit()).count();
  }

  private static BackupException failure(String pTable, Throwable t) {
    if (t instanceof TableNotFoundException) {
      return BackupPreconditions.missingTableError(pTable, t);
    }
    if (t instanceof AccessDeniedException) {
      return BackupException.permissionDenied(pTable, "not allowed to snapshot the table", t,
        "grant the backup user ADMIN permission on the table, then retry");
    }
    return new BackupException(BackupErrorCode.INTERNAL, pTable,
      "snapshot failed: " + BackupException.messageOf(t), "check the HBase master log, then retry",
      t);
  }

  public static BackupException expiredError(String snapshotName, long ttlSeconds,
    long creationTime) {
    return new BackupException(BackupErrorCode.BACKUP_CORRUPT, snapshotName,
      "snapshot " + snapshotName + " expired at "
        + Instant.ofEpochMilli(creationTime + TimeUnit.SECONDS.toMillis(ttlSeconds))
        + ": it was taken with the cluster snapshot TTL of " + ttlSeconds
        + " seconds, and HBase won't restore an expired snapshot",
      "use another backup");
  }
}
