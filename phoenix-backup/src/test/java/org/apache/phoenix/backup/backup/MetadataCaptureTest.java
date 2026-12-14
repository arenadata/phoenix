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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.schema.PIndexState;
import org.apache.phoenix.schema.types.PLong;
import org.apache.phoenix.util.ByteUtil;
import org.junit.Test;

public class MetadataCaptureTest {

  private static final byte[] FAMILY = Bytes.toBytes("0");

  @Test
  public void testUnchangedTablePasses() throws BackupException {
    BackupObject t = table(2, 1000L);
    MetadataCapture.checkUnchanged(t, tableRows(2, 1000L, "ORDERS_IDX"), names("ORDERS_IDX"));
  }

  @Test
  public void testUnchangedIndexPasses() throws BackupException {
    BackupObject i = index(0, 1000L, PIndexState.ACTIVE);
    MetadataCapture.checkUnchanged(i, indexRows(0, 1000L, PIndexState.ACTIVE),
      Collections.emptySet());
  }

  @Test
  public void testDroppedObject() {
    BackupException e =
      expectDdl(table(2, 1000L), Collections.emptyList(), names(), "SALES.ORDERS");
    assertTrue(e.getMessage(), e.getMessage().contains("dropped"));
  }

  @Test
  public void testMetadataVersionChanged() {
    expectDdl(table(2, 1000L), tableRows(3, 1000L), names(), "SALES.ORDERS");
  }

  @Test
  public void testLastDdlTimestampChanged() {
    expectDdl(table(2, 1000L), tableRows(2, 2000L), names(), "SALES.ORDERS");
  }

  @Test
  public void testIndexStateChanged() {
    BackupException e = expectDdl(index(0, 1000L, PIndexState.ACTIVE),
      indexRows(0, 1000L, PIndexState.DISABLE), names(), "SALES.ORDERS_IDX");
    assertTrue(e.getMessage(), e.getMessage().contains("DISABLE"));
  }

  @Test
  public void testIndexCreatedDuringBackup() {
    expectDdl(table(2, 1000L), tableRows(2, 1000L, "ORDERS_IDX", "ORDERS_NEW"), names("ORDERS_IDX"),
      "SALES.ORDERS");
  }

  @Test
  public void testIndexDroppedDuringBackup() {
    expectDdl(table(2, 1000L), tableRows(2, 1000L), names("ORDERS_IDX"), "SALES.ORDERS");
  }

  private static BackupException expectDdl(BackupObject o, List<Cell> rows, Set<String> indexes,
    String objectName) {
    BackupException e = assertThrows("no change detected", BackupException.class,
      () -> MetadataCapture.checkUnchanged(o, rows, indexes));
    assertEquals(e.getMessage(), BackupErrorCode.DDL_DURING_BACKUP, e.getCode());
    assertEquals(objectName, e.getObjectName());
    assertNotNull(e.getNextStep());
    return e;
  }

  private static Set<String> names(String... names) {
    return new HashSet<>(Arrays.asList(names));
  }

  private static BackupObject table(long seqNum, Long lastDdl) {
    BackupObject o = new BackupObject();
    o.setSchema("SALES");
    o.setName("ORDERS");
    o.setType(ObjectKind.TABLE);
    o.setTableSeqNum(seqNum);
    o.setLastDdlTimestamp(lastDdl);
    return o;
  }

  private static BackupObject index(long seqNum, Long lastDdl, PIndexState state) {
    BackupObject o = table(seqNum, lastDdl);
    o.setName("ORDERS_IDX");
    o.setType(ObjectKind.INDEX);
    o.setIndexType("GLOBAL");
    o.setIndexState(state.name());
    return o;
  }

  private static List<Cell> tableRows(long seqNum, long lastDdl, String... indexLinks) {
    byte[] key = Bytes.toBytes("\u0000SALES\u0000ORDERS");
    List<Cell> cells = header(key, seqNum, lastDdl);
    for (String link : indexLinks) {
      cells.add(new KeyValue(ByteUtil.concat(key, new byte[] { 0, 0 }, Bytes.toBytes(link)), FAMILY,
        Bytes.toBytes("LINK_TYPE"), 1L, KeyValue.Type.Put, new byte[] { 1 }));
    }
    return cells;
  }

  private static List<Cell> indexRows(long seqNum, long lastDdl, PIndexState state) {
    byte[] key = Bytes.toBytes("\u0000SALES\u0000ORDERS_IDX");
    List<Cell> cells = header(key, seqNum, lastDdl);
    cells.add(new KeyValue(key, FAMILY, Bytes.toBytes("INDEX_STATE"), 1L, KeyValue.Type.Put,
      Bytes.toBytes(state.getSerializedValue())));
    return cells;
  }

  private static List<Cell> header(byte[] key, long seqNum, long lastDdl) {
    List<Cell> cells = new ArrayList<>();
    cells.add(new KeyValue(key, FAMILY, Bytes.toBytes("TABLE_SEQ_NUM"), 1L, KeyValue.Type.Put,
      PLong.INSTANCE.toBytes(seqNum)));
    cells.add(new KeyValue(key, FAMILY, Bytes.toBytes("LAST_DDL_TIMESTAMP"), 1L, KeyValue.Type.Put,
      PLong.INSTANCE.toBytes(lastDdl)));
    return cells;
  }
}
