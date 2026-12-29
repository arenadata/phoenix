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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.DATA_TABLE_NAME_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LINK_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_TYPE_BYTES;
import static org.junit.Assert.*;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.exceptions.TimeoutIOException;
import org.apache.hadoop.hbase.snapshot.SnapshotDoesNotExistException;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.security.AccessControlException;
import org.apache.phoenix.backup.backup.SnapshotManager;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTable.LinkType;
import org.apache.phoenix.schema.TableNotFoundException;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class CloneServiceTest {

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  @Test
  public void testUnreadableBackupIsPermissionDenied() throws Exception {
    Configuration conf = new Configuration(false);
    conf.set("fs.file.impl", NoAccessFileSystem.class.getName());
    conf.setBoolean("fs.file.impl.disable.cache", true);

    CloneRequest request = new CloneRequest();
    request.setBackupRootDir(tmp.getRoot().toURI().toString());
    request.setBackupId("20261211T000000Z-beef");
    request.setSourceTable("SALES.ORDERS");
    request.setTargetTable("SALES_NEW.ORDERS");

    BackupException e =
      assertThrows(BackupException.class, () -> new CloneService(null, conf).clone(request));

    assertEquals(e.getMessage(), BackupErrorCode.PERMISSION_DENIED, e.getCode());
  }

  @Test
  public void testCatalogRowsThatCanBeClonedPass() throws Exception {
    CloneService.checkCatalogRows(catalogCells(LinkType.INDEX_TABLE), manifest(), nameMapper());
  }

  @Test
  public void testIndexWithoutLinkIsRefusedBeforeTheClone() throws Exception {
    List<Cell> cells = new ArrayList<>(catalogCells(LinkType.INDEX_TABLE));
    cells.removeIf(cell -> Bytes.equals(cell.getRowArray(), cell.getRowOffset(),
      cell.getRowLength(), linkKey(), 0, linkKey().length));
    BackupException e = assertThrows(BackupException.class,
      () -> CloneService.checkCatalogRows(cells, manifest(), nameMapper()));
    assertEquals(e.getMessage(), BackupErrorCode.BACKUP_CORRUPT, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains("no link to index SALES.ORDERS_IDX"));
  }

  @Test
  public void testRowsThatCannotBeRewrittenAreRefusedBeforeTheClone() throws Exception {
    BackupException e = assertThrows(BackupException.class, () -> CloneService
      .checkCatalogRows(catalogCells(LinkType.PARENT_TABLE), manifest(), nameMapper()));
    assertEquals(e.getMessage(), BackupErrorCode.BACKUP_CORRUPT, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains("SALES.ORDERS"));
  }

  private static ClonePlan.Step cloneStep() {
    ClonePlan plan = new ClonePlan();
    plan.add(ClonePlan.StepKind.CLONE_SNAPSHOT, "SNAPSHOT", "SALES_NEW.T", "clone the snapshot");
    return plan.getSteps().get(0);
  }

  @Test
  public void testRollbackErrorDoesNotRepeatTheFailureCodeAndNextStep() {
    BackupException failure = new BackupException(BackupErrorCode.INTERNAL, "SALES_NEW.ORDERS",
      "clone step VERIFY failed: index is gone", "check the cluster is reachable");

    BackupException e = CloneService.leftObjectsAfterRollback(failure, "SALES_NEW.ORDERS",
      Arrays.asList("table SALES_NEW.ORDERS", "sequence S"), "remove them manually");

    assertEquals(BackupErrorCode.PARTIAL, e.getCode());
    assertEquals(
      "PARTIAL: SALES_NEW.ORDERS: clone step VERIFY failed: index is gone."
        + " the rollback left table SALES_NEW.ORDERS, sequence S. Next: remove them manually",
      e.getMessage());
    assertSame(failure, e.getCause());
  }

  @Test
  public void testSnapshotExistsMatchesTheWholeName() throws Exception {
    Admin admin = mock(Admin.class);
    List<String> names =
      Arrays.asList("phx_bkp_1_SALES.ORDERS_op-1", "phx_bkp_1_SALES.ORDERS_op-12");
    when(admin.listSnapshots(any(Pattern.class))).thenAnswer(inv -> {
      Pattern p = inv.getArgument(0);
      return names.stream().filter(name -> p.matcher(name).matches())
        .map(name -> new SnapshotDescription(name, TableName.valueOf("SALES.ORDERS")))
        .collect(Collectors.toList());
    });

    assertNotNull(SnapshotManager.find(admin, "phx_bkp_1_SALES.ORDERS_op-1"));
    assertNull(SnapshotManager.find(admin, "phx_bkp_1_SALES.ORDERS_op-2"));
    assertNull(SnapshotManager.find(admin, "phx_bkp_1_SALES.ORDERS_op"));
  }

  @Test
  public void testPlannedIndexesHaveTheirCloneNames() throws Exception {
    assertEquals(Collections.singletonList("SALES_NEW.ORDERS_ORDERS_IDX"),
      CloneService.plannedIndexes(manifest(), nameMapper()));
  }

  @Test
  public void testCloneNamesThatOthersCreatedAreFound() throws Exception {
    PhoenixConnection conn = mock(PhoenixConnection.class);
    when(conn.unwrap(PhoenixConnection.class)).thenReturn(conn);
    when(conn.getTableFromServerNoCache(Bytes.toBytes("SALES_NEW"), Bytes.toBytes("ORDERS")))
      .thenReturn(mock(PTable.class));
    when(conn.getTableNoCache("SALES_NEW.ORDERS_IDX"))
      .thenThrow(new TableNotFoundException("SALES_NEW", "ORDERS_IDX"));
    when(conn.getTableNoCache("SALES_NEW.ORDERS_IDX2")).thenThrow(new SQLException("no cluster"));
    List<ObjectRef> cloneNames = Arrays.asList(ObjectRef.of(null, "SALES_NEW", "ORDERS"),
      ObjectRef.of(null, "SALES_NEW", "ORDERS_IDX"), ObjectRef.of(null, "SALES_NEW", "ORDERS_IDX2"),
      ObjectRef.of(null, "SALES_NEW", "ORDERS_MINE"));

    // a name the clone can't check counts as taken
    assertEquals(Arrays.asList("SALES_NEW.ORDERS", "SALES_NEW.ORDERS_IDX2"), CloneService
      .namesTakenByOthers(conn, cloneNames, Collections.singleton("SALES_NEW.ORDERS_MINE")));
  }

  private static List<Cell> catalogCells(LinkType linkType) {
    byte[] table = ObjectRef.of(null, "SALES", "ORDERS").catalogKey();
    byte[] index = ObjectRef.of(null, "SALES", "ORDERS_IDX").catalogKey();
    return Arrays.asList(cell(table, TABLE_TYPE_BYTES, Bytes.toBytes("u")),
      cell(linkKey(), LINK_TYPE_BYTES, new byte[] { linkType.getSerializedValue() }),
      cell(index, TABLE_TYPE_BYTES, Bytes.toBytes("i")),
      cell(index, DATA_TABLE_NAME_BYTES, Bytes.toBytes("ORDERS")));
  }

  private static byte[] linkKey() {
    return Bytes.add(ObjectRef.of(null, "SALES", "ORDERS").catalogKey(), new byte[] { 0, 0 },
      Bytes.toBytes("ORDERS_IDX"));
  }

  private static Cell cell(byte[] row, byte[] qualifier, byte[] value) {
    return new KeyValue(row, TABLE_FAMILY_BYTES, qualifier, 1L, value);
  }

  private static Manifest manifest() {
    Manifest m = new Manifest();
    m.setObjects(Arrays.asList(object(1, ObjectKind.TABLE, "ORDERS", null, null),
      object(2, ObjectKind.INDEX, "ORDERS_IDX", "GLOBAL", 1)));
    return m;
  }

  private static BackupObject object(int id, ObjectKind kind, String name, String indexType,
    Integer parentId) {
    BackupObject o = new BackupObject();
    o.setId(id);
    o.setSchema("SALES");
    o.setName(name);
    o.setType(kind);
    o.setIndexType(indexType);
    o.setParentId(parentId);
    o.setPhysicalTable("SALES." + name);
    return o;
  }

  private static NameMapper nameMapper() throws BackupException {
    return NameMapper.build(manifest(), "SALES.ORDERS", "SALES_NEW.ORDERS", Collections.emptyMap(),
      false);
  }

  public static class NoAccessFileSystem extends LocalFileSystem {
    @Override
    public FileStatus getFileStatus(Path f) throws IOException {
      throw new AccessControlException("Permission denied: user=phoenix, access=EXECUTE");
    }
  }
}
