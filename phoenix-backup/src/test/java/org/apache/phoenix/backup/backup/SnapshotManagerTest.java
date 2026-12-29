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

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotFoundException;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.client.SnapshotType;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.hadoop.hbase.snapshot.SnapshotDoesNotExistException;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.junit.Before;
import org.junit.Test;

public class SnapshotManagerTest {

  private static final String ID = "20261210T153012Z-7f3a";
  private static final String PREFIX = "phx_bkp_" + ID + "_";

  private final Map<String, SnapshotDescription> store = new LinkedHashMap<>();
  private final List<SnapshotDescription> requests = new ArrayList<>();
  private final Map<String, IOException> failOnSnapshot = new LinkedHashMap<>();
  private final Set<String> storeAndFail = new HashSet<>();

  private final Map<TableName, TableDescriptor> descriptors = new HashMap<>();

  private Admin admin;
  private long clock = 1_765_380_612_000L;

  @Before
  public void setUp() throws IOException {
    admin = mock(Admin.class);
    doAnswer(inv -> {
      SnapshotDescription d = inv.getArgument(0);
      requests.add(d);
      String table = d.getTableNameAsString();
      if (failOnSnapshot.containsKey(table)) {
        if (storeAndFail.contains(table)) {
          put(d.getName(), d.getTableName());
        }
        throw failOnSnapshot.get(table);
      }
      put(d.getName(), d.getTableName());
      return null;
    }).when(admin).snapshot(any(SnapshotDescription.class));

    when(admin.listSnapshots(any(Pattern.class))).thenAnswer(inv -> {
      Pattern p = inv.getArgument(0);
      return store.values().stream().filter(d -> p.matcher(d.getName()).matches())
        .collect(Collectors.toList());
    });

    doAnswer(inv -> {
      String name = inv.getArgument(0);
      if (store.remove(name) == null) {
        throw new SnapshotDoesNotExistException("no snapshot " + name);
      }
      return null;
    }).when(admin).deleteSnapshot(anyString());

    when(admin.getDescriptor(any(TableName.class))).thenAnswer(inv -> {
      TableName tn = inv.getArgument(0);
      return descriptors.getOrDefault(tn, TableDescriptorBuilder.newBuilder(tn).build());
    });

    when(admin.getRegions(any(TableName.class))).thenAnswer(inv -> {
      TableName tn = inv.getArgument(0);
      return Arrays.asList(region(tn, "", "m", 0, false), region(tn, "m", "", 0, false),
        region(tn, "", "m", 1, false), region(tn, "", "", 0, true));
    });
  }

  @Test
  public void testSnapshotsInOrder() throws Exception {
    List<PhysicalTableEntry> entries =
      new SnapshotManager(admin).snapshotAll(ID, Arrays.asList("SALES.ORDERS", "SALES:ORDERS_IDX"));

    assertEquals(2, requests.size());
    assertEquals(PREFIX + "SALES.ORDERS", requests.get(0).getName());
    assertEquals(TableName.valueOf("SALES.ORDERS"), requests.get(0).getTableName());
    assertEquals(SnapshotType.FLUSH, requests.get(0).getType());
    assertEquals(PREFIX + "SALES_ORDERS_IDX", requests.get(1).getName());
    assertEquals(TableName.valueOf("SALES", "ORDERS_IDX"), requests.get(1).getTableName());
    assertEquals(SnapshotType.FLUSH, requests.get(1).getType());
    assertEquals(2, entries.size());

    PhysicalTableEntry first = entries.get(0);
    assertEquals("SALES.ORDERS", first.getName());
    assertEquals(PREFIX + "SALES.ORDERS", first.getSnapshot());
    assertEquals("the master's creation time, ISO-8601 UTC",
      Instant.ofEpochMilli(store.get(PREFIX + "SALES.ORDERS").getCreationTime()).toString(),
      first.getSnapshotTime());
    assertEquals("primary replicas, no split parents", 2, first.getRegions());
    assertNull(first.getSizeBytes());
    assertEquals("SALES:ORDERS_IDX", entries.get(1).getName());
    assertEquals(PREFIX + "SALES_ORDERS_IDX", entries.get(1).getSnapshot());
  }

  @Test
  public void testReadOnlyTableIsSnapshotWithoutFlush() throws Exception {
    // HBase can't flush a read-only table and would retry the snapshot forever
    TableName orders = TableName.valueOf("SALES.ORDERS");
    descriptors.put(orders, TableDescriptorBuilder.newBuilder(orders).setReadOnly(true).build());

    new SnapshotManager(admin).snapshotAll(ID, Arrays.asList("SALES.ORDERS", "SALES.CUSTOMERS"));

    assertEquals(SnapshotType.SKIPFLUSH, requests.get(0).getType());
    assertEquals(SnapshotType.FLUSH, requests.get(1).getType());
  }

  @Test
  public void testTableBeingRestoredIsRefused() throws Exception {
    TableName customers = TableName.valueOf("SALES.CUSTOMERS");
    descriptors.put(customers, TableDescriptorBuilder.newBuilder(customers).setReadOnly(true)
      .setValue("phoenix.restore.readonly.owner", "token").build());

    BackupException e = expectFailure(Arrays.asList("SALES.ORDERS", "SALES.CUSTOMERS"));

    assertEquals(BackupErrorCode.CONFLICT, e.getCode());
    assertEquals("SALES.CUSTOMERS", e.getObjectName());
    assertTrue(e.getMessage(), e.getMessage().contains("is being restored"));
    assertEquals("only SALES.ORDERS was requested", 1, requests.size());
    assertTrue(store.keySet().toString(), store.isEmpty());
  }

  @Test
  public void testSnapshotsDoNotExpire() throws Exception {
    new SnapshotManager(admin).snapshotAll(ID, Arrays.asList("SALES.ORDERS", "SALES:ORDERS_IDX"));

    for (SnapshotDescription d : requests) {
      // without TTL or with one HBase doesn't send, the cluster default TTL applies
      assertTrue(d.getName(), d.getTtl() > 0);
      assertTrue(d.getName(), d.getTtl() < TimeUnit.MILLISECONDS.toSeconds(Long.MAX_VALUE));
      assertFalse(d.getName(), SnapshotDescriptionUtils.isExpiredSnapshot(d.getTtl(), clock,
        clock + TimeUnit.DAYS.toMillis(365L * 500)));
    }
  }

  @Test
  public void testExistingSnapshotNameIsNotReused() throws Exception {
    put(PREFIX + "SALES.ORDERS", TableName.valueOf("SALES.ORDERS"));
    List<PhysicalTableEntry> entries =
      new SnapshotManager(admin).snapshotAll(ID, Collections.singletonList("SALES.ORDERS"));
    assertEquals(PREFIX + "SALES.ORDERS_2", entries.get(0).getSnapshot());
  }

  @Test
  public void testFailureDeletesOnlyTheSnapshotsItTook() throws Exception {
    put("someone_else", TableName.valueOf("SALES.ORDERS"));
    put(PREFIX + "SALES.ORDERS", TableName.valueOf("SALES.ORDERS"));
    failOnSnapshot.put("SALES.CUSTOMERS", new IOException("region server down"));

    BackupException e = expectFailure(
      Arrays.asList("SALES.ORDERS", "SALES.PAYMENTS", "SALES.CUSTOMERS", "SALES.EVENTS"));
    assertEquals(BackupErrorCode.INTERNAL, e.getCode());
    assertEquals("SALES.CUSTOMERS", e.getObjectName());
    assertTrue(e.getMessage(), e.getMessage().contains("region server down"));
    assertEquals("SALES.EVENTS was never attempted", 3, requests.size());
    assertEquals(new HashSet<>(Arrays.asList("someone_else", PREFIX + "SALES.ORDERS")),
      store.keySet());
  }

  @Test
  public void testSnapshotCompletedDespiteClientErrorIsDeleted() throws Exception {
    failOnSnapshot.put("SALES.ORDERS", new IOException("timed out waiting for the master"));
    storeAndFail.add("SALES.ORDERS");
    expectFailure(Collections.singletonList("SALES.ORDERS"));
    assertTrue(store.keySet().toString(), store.isEmpty());
  }

  @Test
  public void testMissingTableIsPreconditionFailed() throws Exception {
    failOnSnapshot.put("SALES.ORDERS", new TableNotFoundException("SALES.ORDERS"));
    BackupException e = expectFailure(Collections.singletonList("SALES.ORDERS"));
    assertEquals(BackupErrorCode.PRECONDITION_FAILED, e.getCode());
    assertEquals("SALES.ORDERS", e.getObjectName());
  }

  @Test
  public void testAccessDeniedIsPermissionDenied() throws Exception {
    failOnSnapshot.put("SALES.ORDERS", new AccessDeniedException("Insufficient permissions"));
    BackupException e = expectFailure(Collections.singletonList("SALES.ORDERS"));
    assertEquals(BackupErrorCode.PERMISSION_DENIED, e.getCode());
    assertEquals("SALES.ORDERS", e.getObjectName());
  }

  @Test
  public void testDeleteAllOfDeletesOnlyThatBackupsSnapshots() throws Exception {
    put(PREFIX + "SALES.ORDERS", TableName.valueOf("SALES.ORDERS"));
    put(PREFIX + "SALES_ORDERS_IDX_2", TableName.valueOf("SALES:ORDERS_IDX"));
    put("phx_bkp_20261211T090000Z-0001_SALES.ORDERS", TableName.valueOf("SALES.ORDERS"));
    put("someone_else", TableName.valueOf("SALES.ORDERS"));

    new SnapshotManager(admin).deleteAllOf(ID);

    assertEquals(
      new HashSet<>(Arrays.asList("phx_bkp_20261211T090000Z-0001_SALES.ORDERS", "someone_else")),
      store.keySet());
  }

  @Test
  public void testSnapshotsLeftBehindAreRememberedAcrossCalls() throws Exception {
    put("a", TableName.valueOf("SALES.ORDERS"));
    Set<String> stuck = new HashSet<>(Arrays.asList("a", "b"));
    doAnswer(inv -> {
      String name = inv.getArgument(0);
      if (stuck.contains(name)) {
        throw new IOException("master busy");
      }
      if (store.remove(name) == null) {
        throw new SnapshotDoesNotExistException(name);
      }
      return null;
    }).when(admin).deleteSnapshot(anyString());
    SnapshotManager manager = new SnapshotManager(admin);

    manager.deleteQuietly(Collections.singletonList("a"));
    manager.deleteQuietly(Collections.singletonList("b"));
    assertEquals(Arrays.asList("a", "b"), manager.getLeftBehind());

    stuck.remove("a");
    manager.deleteQuietly(Collections.singletonList("a"));
    assertEquals(Collections.singletonList("b"), manager.getLeftBehind());
  }

  @Test
  public void testFailedSnapshotsThatCannotBeDeletedAreLeftBehind() throws Exception {
    failOnSnapshot.put("SALES.PAYMENTS", new IOException("region server down"));
    doAnswer(inv -> {
      throw new IOException("master busy");
    }).when(admin).deleteSnapshot(anyString());
    SnapshotManager manager = new SnapshotManager(admin);

    assertThrows(BackupException.class,
      () -> manager.snapshotAll(ID, Arrays.asList("SALES.ORDERS", "SALES.PAYMENTS")));

    assertEquals(Arrays.asList(PREFIX + "SALES.ORDERS", PREFIX + "SALES.PAYMENTS"),
      manager.getLeftBehind());
  }

  @Test
  public void testSnapshotTakenAgainUnderTheSameNameIsNotLeftBehind() throws Exception {
    // the delete timed out on the client, but the master deleted the snapshot
    doAnswer(inv -> {
      store.remove((String) inv.getArgument(0));
      throw new IOException("timed out waiting for the master");
    }).when(admin).deleteSnapshot(anyString());

    SnapshotManager manager = new SnapshotManager(admin);
    manager.snapshotAll(ID, Collections.singletonList("SALES.ORDERS"));
    manager.deleteQuietly(Collections.singletonList(PREFIX + "SALES.ORDERS"));

    manager.snapshotAll(ID, Collections.singletonList("SALES.ORDERS"));

    assertEquals(Collections.singleton(PREFIX + "SALES.ORDERS"), store.keySet());
    assertEquals(Collections.emptyList(), manager.getLeftBehind());
  }

  @Test
  public void testSnapshotsLeftBehindAreAddedToTheError() throws Exception {
    doAnswer(inv -> {
      throw new IOException("master busy");
    }).when(admin).deleteSnapshot(anyString());
    SnapshotManager manager = new SnapshotManager(admin);
    BackupException failure = new BackupException(BackupErrorCode.DDL_DURING_BACKUP, "SALES.ORDERS",
      "the table changed during the backup", "back up again");
    assertSame(failure, manager.withLeftBehind(failure));

    manager.deleteQuietly(Collections.singletonList("a"));
    BackupException e = manager.withLeftBehind(failure);

    assertEquals(BackupErrorCode.DDL_DURING_BACKUP, e.getCode());
    assertEquals("SALES.ORDERS", e.getObjectName());
    assertEquals("DDL_DURING_BACKUP: SALES.ORDERS: the table changed during the backup,"
      + " snapshot a could not be deleted and keeps its HFiles."
      + " Next: back up again, then run delete_snapshot 'a' in the HBase shell", e.getMessage());
  }

  @Test
  public void testDeleteQuietlyNeverThrows() throws Exception {
    put("a", TableName.valueOf("SALES.ORDERS"));
    put("c", TableName.valueOf("SALES.ORDERS"));
    doAnswer(inv -> {
      String name = inv.getArgument(0);
      if ("b".equals(name)) {
        throw new IllegalStateException("unexpected");
      }
      if (store.remove(name) == null) {
        throw new SnapshotDoesNotExistException(name);
      }
      return null;
    }).when(admin).deleteSnapshot(anyString());
    List<String> notDeleted =
      new SnapshotManager(admin).deleteQuietly(Arrays.asList("a", "b", "missing", "c"));
    assertTrue(store.keySet().toString(), store.isEmpty());
    assertEquals(Collections.singletonList("b"), notDeleted);
    assertEquals(
      Collections.singletonList("snapshot b could not be deleted and keeps its HFiles:"
        + " delete it in the HBase shell with delete_snapshot 'b'"),
      SnapshotManager.notDeletedWarnings(notDeleted));
  }

  @Test
  public void testHookRunsAfterEachSnapshot() throws Exception {
    List<String> calls = new ArrayList<>();
    SnapshotManager snapshotManager = new SnapshotManager(admin);
    snapshotManager.setAfterSnapshotHook(table -> {
      assertTrue("hook ran before the snapshot of " + table,
        store.containsKey(PREFIX + table.replace(':', '_')));
      calls.add(table);
    });
    snapshotManager.snapshotAll(ID, Arrays.asList("SALES.ORDERS", "SALES:CUSTOMERS"));
    assertEquals(Arrays.asList("SALES.ORDERS", "SALES:CUSTOMERS"), calls);
  }

  @Test
  public void testHookFailureDeletesSnapshots() throws Exception {
    SnapshotManager snapshotManager = new SnapshotManager(admin);
    snapshotManager.setAfterSnapshotHook(table -> {
      if ("SALES.CUSTOMERS".equals(table)) {
        throw new IllegalStateException("hook failed");
      }
    });
    BackupException e = assertThrows(BackupException.class, () -> snapshotManager.snapshotAll(ID,
      Arrays.asList("SALES.ORDERS", "SALES.CUSTOMERS", "SALES.PAYMENTS")));
    assertEquals(BackupErrorCode.INTERNAL, e.getCode());
    assertEquals("SALES.CUSTOMERS", e.getObjectName());
    assertTrue(store.keySet().toString(), store.isEmpty());
  }

  private BackupException expectFailure(List<String> tables) {
    BackupException e =
      assertThrows(BackupException.class, () -> new SnapshotManager(admin).snapshotAll(ID, tables));
    assertNotNull("no next step: " + e.getMessage(), e.getNextStep());
    return e;
  }

  private void put(String name, TableName table) {
    store.put(name, new SnapshotDescription(name, table, SnapshotType.FLUSH, null, clock++, 2,
      Collections.emptyMap()));
  }

  private static RegionInfo region(TableName tn, String start, String end, int replica,
    boolean splitParent) {
    return RegionInfoBuilder.newBuilder(tn).setStartKey(Bytes.toBytes(start))
      .setEndKey(Bytes.toBytes(end)).setReplicaId(replica).setSplit(splitParent).build();
  }
}
