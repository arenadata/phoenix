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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import java.util.Collections;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.client.SnapshotType;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.junit.Test;

public class BackupSnapshotCheckerTest {

  private static final long CLUSTER = 1_700_000_000_000L;
  private static final String SNAPSHOT = "phx_bkp_20261211T000000Z-beef_SALES.ORDERS";

  @Test
  public void testSnapshotOfTheBackedUpTableAtItsTimeIsTheBackups() {
    assertTrue(BackupSnapshotChecker.isBackupSnapshot(entry(), snapshot("SALES.ORDERS", CLUSTER)));
  }

  @Test
  public void testSnapshotOfAnotherTableIsNotTheBackups() {
    assertFalse(
      BackupSnapshotChecker.isBackupSnapshot(entry(), snapshot("SALES.CUSTOMERS", CLUSTER)));
  }

  @Test
  public void testSnapshotTakenAtAnotherTimeIsNotTheBackups() {
    assertFalse(
      BackupSnapshotChecker.isBackupSnapshot(entry(), snapshot("SALES.ORDERS", CLUSTER + 1)));
  }

  @Test
  public void testMissingSnapshotIsNotTheBackups() {
    assertFalse(BackupSnapshotChecker.isBackupSnapshot(entry(), null));
  }

  @Test
  public void testSnapshotPastItsTtlIsExpired() {
    assertTrue(
      BackupSnapshotChecker.isExpired(snapshot("SALES.ORDERS", CLUSTER, 60), CLUSTER + 61_000));
    assertFalse(
      BackupSnapshotChecker.isExpired(snapshot("SALES.ORDERS", CLUSTER, 60), CLUSTER + 59_000));
    assertFalse("no TTL",
      BackupSnapshotChecker.isExpired(snapshot("SALES.ORDERS", CLUSTER),
        CLUSTER + 1_000_000_000_000L));
  }

  @Test
  public void testExpiredSnapshotInTheClusterIsRefused() throws Exception {
    BackupSnapshotChecker.checkInClusterSnapshot("b1", entry(),
      snapshot("SALES.ORDERS", CLUSTER, 60), CLUSTER + 59_000);

    BackupException e = assertThrows(BackupException.class,
      () -> BackupSnapshotChecker.checkInClusterSnapshot("b1", entry(),
        snapshot("SALES.ORDERS", CLUSTER, 60), CLUSTER + 61_000));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, e.getCode());
    assertEquals(SNAPSHOT, e.getObjectName());
    assertTrue(e.getMessage(), e.getMessage().contains("expired"));
  }

  @Test
  public void testMissingSnapshotInTheClusterIsRefused() {
    BackupException e = assertThrows(BackupException.class,
      () -> BackupSnapshotChecker.checkInClusterSnapshot("b1", entry(), null, CLUSTER));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains("is not in the cluster"));
  }

  private static PhysicalTableEntry entry() {
    PhysicalTableEntry e = new PhysicalTableEntry();
    e.setName("SALES.ORDERS");
    e.setSnapshot(SNAPSHOT);
    e.setSnapshotTime(Instant.ofEpochMilli(CLUSTER).toString());
    return e;
  }

  private static SnapshotDescription snapshot(String table, long creationTime) {
    return new SnapshotDescription(SNAPSHOT, TableName.valueOf(table), SnapshotType.FLUSH, null,
      creationTime, 2, Collections.emptyMap());
  }

  private static SnapshotDescription snapshot(String table, long creationTime, long ttlSeconds) {
    return new SnapshotDescription(SNAPSHOT, TableName.valueOf(table), SnapshotType.FLUSH, null,
      creationTime, 2, Collections.singletonMap("TTL", ttlSeconds));
  }
}
