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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import org.apache.hadoop.hbase.NamespaceNotFoundException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.client.SnapshotType;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.junit.Test;

public class ClonePlannerTest {

  private static final long CLUSTER = 1_700_000_000_000L;

  @Test
  public void testBackupFromOlderOrSameCatalogVersionIsAccepted() throws Exception {
    ClonePlanner.checkCatalogVersion("b1", CLUSTER - 1, CLUSTER);
    ClonePlanner.checkCatalogVersion("b1", CLUSTER, CLUSTER);
  }

  @Test
  public void testBackupFromNewerCatalogVersionIsRefused() {
    BackupException e = assertThrows(BackupException.class,
      () -> ClonePlanner.checkCatalogVersion("b1", CLUSTER + 1, CLUSTER));
    assertEquals(BackupErrorCode.INCOMPATIBLE_VERSION, e.getCode());
    assertEquals("b1", e.getObjectName());
  }

  private static final String SNAPSHOT = "phx_bkp_20261211T000000Z-beef_SALES.ORDERS";

  @Test
  public void testSnapshotOfTheBackedUpTableAtItsTimeIsTheBackups() {
    assertTrue(ClonePlanner.isBackupSnapshot(entry(), snapshot("SALES.ORDERS", CLUSTER)));
  }

  @Test
  public void testSnapshotOfAnotherTableIsNotTheBackups() {
    assertFalse(ClonePlanner.isBackupSnapshot(entry(), snapshot("SALES.CUSTOMERS", CLUSTER)));
  }

  @Test
  public void testSnapshotTakenAtAnotherTimeIsNotTheBackups() {
    assertFalse(ClonePlanner.isBackupSnapshot(entry(), snapshot("SALES.ORDERS", CLUSTER + 1)));
  }

  @Test
  public void testMissingSnapshotIsNotTheBackups() {
    assertFalse(ClonePlanner.isBackupSnapshot(entry(), null));
  }

  @Test
  public void testSnapshotPastItsTtlIsExpired() {
    assertTrue(ClonePlanner.isExpired(snapshot("SALES.ORDERS", CLUSTER, 60), CLUSTER + 61_000));
    assertFalse(ClonePlanner.isExpired(snapshot("SALES.ORDERS", CLUSTER, 60), CLUSTER + 59_000));
    assertFalse("no TTL",
      ClonePlanner.isExpired(snapshot("SALES.ORDERS", CLUSTER), CLUSTER + 1_000_000_000_000L));
  }

  @Test
  public void testExpiredSnapshotInTheClusterIsRefused() throws Exception {
    ClonePlanner.checkInClusterSnapshot("b1", entry(), snapshot("SALES.ORDERS", CLUSTER, 60),
      CLUSTER + 59_000);

    BackupException e =
      assertThrows(BackupException.class, () -> ClonePlanner.checkInClusterSnapshot("b1", entry(),
        snapshot("SALES.ORDERS", CLUSTER, 60), CLUSTER + 61_000));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, e.getCode());
    assertEquals(SNAPSHOT, e.getObjectName());
    assertTrue(e.getMessage(), e.getMessage().contains("expired"));
  }

  @Test
  public void testMissingSnapshotInTheClusterIsRefused() {
    BackupException e = assertThrows(BackupException.class,
      () -> ClonePlanner.checkInClusterSnapshot("b1", entry(), null, CLUSTER));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains("is not in the cluster"));
  }

  @Test
  public void testCloneIntoMissingNamespaceIsRefused() throws Exception {
    Admin admin = mock(Admin.class);
    when(admin.getNamespaceDescriptor("SALES_NEW"))
      .thenThrow(new NamespaceNotFoundException("SALES_NEW"));
    BackupException e = assertThrows(BackupException.class, () -> ClonePlanner
      .checkNamespacesExist(admin, Arrays.asList("SALES_NEW:ORDERS", "SALES_NEW:ORDERS_IDX")));
    assertEquals(BackupErrorCode.PRECONDITION_FAILED, e.getCode());
    assertEquals("SALES_NEW", e.getObjectName());
    assertTrue(e.getMessage(), e.getMessage().contains("CREATE SCHEMA \"SALES_NEW\""));
  }

  @Test
  public void testEachNamespaceIsCheckedOnceAndTheDefaultOneNever() throws Exception {
    Admin admin = mock(Admin.class);
    ClonePlanner.checkNamespacesExist(admin,
      Arrays.asList("SALES_NEW:ORDERS", "SALES_NEW:ORDERS_IDX", "SALES.ORDERS"));
    verify(admin, times(1)).getNamespaceDescriptor("SALES_NEW");
    verify(admin, never()).getNamespaceDescriptor("default");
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
