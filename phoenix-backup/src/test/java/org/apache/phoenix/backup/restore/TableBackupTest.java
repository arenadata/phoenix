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
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.INDEX_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LINK_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_SEQ_NUM_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.VIEW_INDEX_ID_BYTES;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.SourceInfo;
import org.apache.phoenix.schema.PTable.IndexType;
import org.apache.phoenix.schema.PTable.LinkType;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.types.PLong;
import org.apache.phoenix.schema.types.PSmallint;
import org.junit.Test;

public class TableBackupTest {

  private final List<Cell> cells = new ArrayList<>();
  private final List<BackupObject> objects = new ArrayList<>();

  @Test
  public void highestLocalIndexIdIgnoresGlobalIndexes() throws Exception {
    addTable();
    addIndex("G", IndexType.GLOBAL);
    addLocalIndex("L1", (short) -32768);
    addLocalIndex("L2", (short) -32766);
    assertEquals(-32766, savedTable().highestLocalIndexId());
  }

  @Test
  public void noLocalIndexes() throws Exception {
    addTable();
    assertEquals(Long.MIN_VALUE, savedTable().highestLocalIndexId());
  }

  @Test
  public void localIndexWithoutIdIsRefused() {
    addTable();
    addLocalIndex("L1", (short) -32768).setViewIndexId(null);
    BackupException error = assertThrows(BackupException.class, this::savedTable);
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, error.getCode());
    assertTrue(error.getMessage(), error.getMessage().contains("L1"));
  }

  private TableBackup savedTable() throws BackupException {
    Manifest manifest = new Manifest();
    manifest.setBackupId("backup");
    manifest.setSource(new SourceInfo());
    return new TableBackup(manifest, objects, cells, Collections.singletonMap("T", "snapshot"));
  }

  private void addTable() {
    addObject("T", ObjectKind.TABLE, PTableType.TABLE);
  }

  private BackupObject addLocalIndex(String name, short id) {
    BackupObject index = addIndex(name, IndexType.LOCAL);
    index.setPhysicalTable("T");
    index.setViewIndexId(String.valueOf(id));
    index.setViewIndexIdType("SMALLINT");
    addCell(index, VIEW_INDEX_ID_BYTES, PSmallint.INSTANCE.toBytes(id));
    return index;
  }

  private BackupObject addIndex(String name, IndexType type) {
    BackupObject index = addObject(name, ObjectKind.INDEX, PTableType.INDEX);
    index.setIndexType(type.name());
    addCell(index, INDEX_TYPE_BYTES, new byte[] { type.getSerializedValue() });
    addCell(index, DATA_TABLE_NAME_BYTES, Bytes.toBytes("T"));
    byte[] link = Bytes.add(objects.get(0).ref().catalogKey(), new byte[2], Bytes.toBytes(name));
    addCell(link, LINK_TYPE_BYTES, new byte[] { LinkType.INDEX_TABLE.getSerializedValue() });
    return index;
  }

  private BackupObject addObject(String name, ObjectKind kind, PTableType type) {
    BackupObject object = new BackupObject();
    object.setName(name);
    object.setPhysicalTable(name);
    object.setType(kind);
    addCell(object, TABLE_TYPE_BYTES, Bytes.toBytes(type.getSerializedValue()));
    addCell(object, TABLE_SEQ_NUM_BYTES, PLong.INSTANCE.toBytes(0L));
    objects.add(object);
    return object;
  }

  private void addCell(BackupObject object, byte[] column, byte[] value) {
    addCell(object.ref().catalogKey(), column, value);
  }

  private void addCell(byte[] row, byte[] column, byte[] value) {
    cells.add(new KeyValue(row, TABLE_FAMILY_BYTES, column, 1L, value));
  }
}
