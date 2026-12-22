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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.COLUMN_QUALIFIER_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.DATA_TABLE_NAME_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.DATA_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.INDEX_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.IS_NAMESPACE_MAPPED_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LAST_DDL_TIMESTAMP_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LINK_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.PHYSICAL_TABLE_NAME_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_SEQ_NUM_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.VIEW_INDEX_ID_BYTES;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.restore.planner.PhoenixTableDefinition;
import org.apache.phoenix.backup.restore.planner.RestorePlanner;
import org.apache.phoenix.schema.PTable.IndexType;
import org.apache.phoenix.schema.PTable.LinkType;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.types.PBoolean;
import org.apache.phoenix.schema.types.PLong;
import org.apache.phoenix.schema.types.PSmallint;
import org.apache.phoenix.util.ByteUtil;
import org.junit.Test;

public class SavedSystemCatalogRowsTest {

  private final List<Cell> cells = new ArrayList<>();
  private final BackupObject table = object("Orders", null);
  private final BackupObject index = object("ByAmount", IndexType.LOCAL);
  private final byte[] key = table.ref().catalogKey();
  private final byte[] indexKey = index.ref().catalogKey();
  private final byte[] link = Bytes.add(key, new byte[] { 0, 0 }, Bytes.toBytes(index.getName()));

  private BackupObject object(String name, IndexType type) {
    BackupObject obj = new BackupObject();
    obj.setSchema("S");
    obj.setName(name);
    obj.setPhysicalTable("S:Original");
    obj.setType(type == null ? ObjectKind.TABLE : ObjectKind.INDEX);
    byte[] row = obj.ref().catalogKey();
    PTableType kind = type == null ? PTableType.TABLE : PTableType.INDEX;
    add(row, TABLE_TYPE_BYTES, Bytes.toBytes(kind.getSerializedValue()));
    add(row, TABLE_SEQ_NUM_BYTES, PLong.INSTANCE.toBytes(0L));
    add(row, LAST_DDL_TIMESTAMP_BYTES, PLong.INSTANCE.toBytes(123L));
    add(row, IS_NAMESPACE_MAPPED_BYTES, PBoolean.INSTANCE.toBytes(true));
    if (type == null) {
      add(row, PHYSICAL_TABLE_NAME_BYTES, Bytes.toBytes("Original"));
    } else {
      obj.setIndexType(type.name());
      if (type == IndexType.LOCAL) {
        obj.setViewIndexId("-32768");
        obj.setViewIndexIdType("SMALLINT");
        add(row, VIEW_INDEX_ID_BYTES, PSmallint.INSTANCE.toBytes(Short.MIN_VALUE));
      }
      add(row, INDEX_TYPE_BYTES, new byte[] { type.getSerializedValue() });
      add(row, DATA_TABLE_NAME_BYTES, Bytes.toBytes(table.getName()));
    }
    return obj;
  }

  private void add(byte[] row, byte[] qualifier, byte[] value) {
    cells.add(new KeyValue(row, TABLE_FAMILY_BYTES, qualifier, 123L, value));
  }

  private SavedSystemCatalogRows prepare() throws BackupException {
    return RestorePlanner.prepareCatalog(Arrays.asList(table, index), cells, true);
  }

  private static byte[] value(Mutation row, byte[] qualifier) {
    Cell cell = row.get(TABLE_FAMILY_BYTES, qualifier).get(0);
    assertEquals(HConstants.LATEST_TIMESTAMP, cell.getTimestamp());
    return CellUtil.cloneValue(cell);
  }

  @Test
  public void keepsOriginalMappingAndOnlySelectedRows() throws Exception {
    byte[] amount = ByteUtil.concat(key, new byte[] { 0 }, Bytes.toBytes("AMOUNT"),
      new byte[] { 0 }, Bytes.toBytes("0"));
    byte[] physical = Bytes.add(indexKey, Bytes.toBytes("\0\0S:Original"));
    byte[] encoded = new byte[] { 0, 12 };
    byte[] localId = PSmallint.INSTANCE.toBytes(Short.MIN_VALUE);
    add(amount, COLUMN_QUALIFIER_BYTES, encoded);
    add(physical, LINK_TYPE_BYTES, new byte[] { LinkType.PHYSICAL_TABLE.getSerializedValue() });
    add(link, LINK_TYPE_BYTES, new byte[] { LinkType.INDEX_TABLE.getSerializedValue() });
    add(ObjectRef.of(null, "S", "Orders2").catalogKey(), TABLE_SEQ_NUM_BYTES, encoded);
    add(ObjectRef.of(null, "OTHER", "Orders").catalogKey(), TABLE_SEQ_NUM_BYTES, encoded);
    add(ObjectRef.of("tenant", "S", "Orders").catalogKey(), TABLE_SEQ_NUM_BYTES, encoded);
    Collections.reverse(cells);
    SavedSystemCatalogRows prepared = prepare();
    List<Mutation> rows = prepared.tableRows();
    assertEquals(2, rows.size());
    Mutation header = rows.get(0);
    assertArrayEquals(key, header.getRow());
    assertArrayEquals(Bytes.toBytes("Original"), value(header, PHYSICAL_TABLE_NAME_BYTES));
    assertArrayEquals(PBoolean.INSTANCE.toBytes(true), value(header, IS_NAMESPACE_MAPPED_BYTES));
    assertTrue(header.get(TABLE_FAMILY_BYTES, LAST_DDL_TIMESTAMP_BYTES).isEmpty());
    assertArrayEquals(amount, rows.get(1).getRow());
    assertArrayEquals(encoded, value(rows.get(1), COLUMN_QUALIFIER_BYTES));
    List<Mutation> child = prepared.indexRows(index.ref(), 9L);
    assertEquals(4, child.size());
    assertArrayEquals(localId, value(child.get(0), VIEW_INDEX_ID_BYTES));
    assertArrayEquals(Bytes.toBytes("Orders"), value(child.get(0), DATA_TABLE_NAME_BYTES));
    assertArrayEquals(physical, child.get(1).getRow());
    assertArrayEquals(link, child.get(2).getRow());
    assertArrayEquals(key, child.get(3).getRow());
    assertArrayEquals(PLong.INSTANCE.toBytes(9L), value(child.get(3), TABLE_SEQ_NUM_BYTES));
    assertArrayEquals(PLong.INSTANCE.toBytes(10L),
      value(prepared.indexRows(index.ref(), 10L).get(3), TABLE_SEQ_NUM_BYTES));
    for (Cell cell : cells) {
      assertEquals(123L, cell.getTimestamp());
    }
  }

  private void addPrimaryKey(byte[] header, String column, long created) {
    byte[] row = Bytes.add(header, new byte[] { 0 }, Bytes.toBytes(column));
    cells.add(new KeyValue(row, TABLE_FAMILY_BYTES, DATA_TYPE_BYTES, created, new byte[4]));
  }

  private static List<Cell> written(List<Mutation> rows, long now) {
    List<Cell> result = new ArrayList<>();
    for (Mutation row : rows) {
      for (Cell cell : row.getFamilyCellMap().get(TABLE_FAMILY_BYTES)) {
        result.add(new KeyValue(CellUtil.cloneRow(cell), TABLE_FAMILY_BYTES,
          CellUtil.cloneQualifier(cell), now, CellUtil.cloneValue(cell)));
      }
    }
    return result;
  }

  @Test
  public void aRestoredTableIsStillTheOneThatWasBackedUp() throws Exception {
    add(link, LINK_TYPE_BYTES, new byte[] { LinkType.INDEX_TABLE.getSerializedValue() });
    addPrimaryKey(key, "ID", 100L);
    PhoenixTableDefinition saved = new PhoenixTableDefinition(table.ref(), cells);
    List<Cell> restored = written(prepare().tableRows(), 500L);
    PhoenixTableDefinition live = new PhoenixTableDefinition(table.ref(), restored);
    assertTrue(saved.isSameTable(live));
    assertTrue(live.isSameTable(saved));
    assertEquals(Collections.emptyList(), saved.compareTableProperties(live, "T"));

    // Dropped and created again with the same columns
    List<Cell> recreated = new ArrayList<>();
    recreated.add(new KeyValue(Bytes.add(key, new byte[] { 0 }, Bytes.toBytes("ID")),
      TABLE_FAMILY_BYTES, DATA_TYPE_BYTES, 700L, new byte[4]));
    assertFalse(saved.isSameTable(new PhoenixTableDefinition(table.ref(), recreated)));
    assertFalse(live.isSameTable(new PhoenixTableDefinition(table.ref(), recreated)));
  }

  @Test
  public void associatesEachIndexWithItsOwnLink() throws Exception {
    BackupObject global = object("ByCustomer", IndexType.GLOBAL);
    global.setPhysicalTable("S:ByCustomer");
    byte[] globalLink = Bytes.add(key, new byte[] { 0, 0 }, Bytes.toBytes(global.getName()));
    add(globalLink, LINK_TYPE_BYTES, new byte[] { LinkType.INDEX_TABLE.getSerializedValue() });
    add(link, LINK_TYPE_BYTES, new byte[] { LinkType.INDEX_TABLE.getSerializedValue() });
    SavedSystemCatalogRows prepared =
      RestorePlanner.prepareCatalog(Arrays.asList(table, global, index), cells, true);
    assertEquals(1, prepared.tableRows().size());
    assertArrayEquals(globalLink, prepared.indexRows(global.ref(), 3L).get(1).getRow());
    assertArrayEquals(link, prepared.indexRows(index.ref(), 4L).get(1).getRow());
    assertThrows(IllegalArgumentException.class,
      () -> prepared.indexRows(ObjectRef.of(null, "OTHER", global.getName()), 5L));
  }

  @Test
  public void acceptsOnlyZeroPaddingOnSequenceGeneratedLocalIds() throws Exception {
    add(link, LINK_TYPE_BYTES, new byte[] { LinkType.INDEX_TABLE.getSerializedValue() });
    byte[] id = PSmallint.INSTANCE.toBytes(Short.MIN_VALUE);
    cells.removeIf(cell -> CellUtil.matchingQualifier(cell, VIEW_INDEX_ID_BYTES));
    add(indexKey, VIEW_INDEX_ID_BYTES, Bytes.add(id, new byte[] { 0 }));
    prepare();
    cells.removeIf(cell -> CellUtil.matchingQualifier(cell, VIEW_INDEX_ID_BYTES));
    add(indexKey, VIEW_INDEX_ID_BYTES, Bytes.add(id, new byte[] { 1 }));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT,
      assertThrows(BackupException.class, this::prepare).getCode());
  }

  @Test
  public void rejectsManifestLocalIdAndTypeDrift() {
    add(link, LINK_TYPE_BYTES, new byte[] { LinkType.INDEX_TABLE.getSerializedValue() });
    index.setViewIndexId("999");
    assertEquals(BackupErrorCode.BACKUP_CORRUPT,
      assertThrows(BackupException.class, this::prepare).getCode());
    index.setViewIndexId("-32768");
    index.setViewIndexIdType("BIGINT");
    assertEquals(BackupErrorCode.BACKUP_CORRUPT,
      assertThrows(BackupException.class, this::prepare).getCode());
  }

  @Test
  public void rejectsMissingOrForeignIndexLinks() {
    assertEquals(BackupErrorCode.BACKUP_CORRUPT,
      assertThrows(BackupException.class, this::prepare).getCode());
    add(link, LINK_TYPE_BYTES, new byte[] { LinkType.INDEX_TABLE.getSerializedValue() });
    add(Bytes.add(key, Bytes.toBytes("\0\0OTHER")), LINK_TYPE_BYTES,
      new byte[] { LinkType.INDEX_TABLE.getSerializedValue() });
    assertEquals(BackupErrorCode.BACKUP_CORRUPT,
      assertThrows(BackupException.class, this::prepare).getCode());
  }

  /**
   * These names must never change, because SYSTEM.CATALOG already has them in every restored table.
   * <ul>
   * <li>With another origin name, a restored table looks like one that was dropped and created
   * again. Restore then rejects its older backups.</li>
   * <li>With another ID name, resume and rollback don't recognize the rows of an unfinished restore
   * that an older version of the tool started.</li>
   * </ul>
   */
  @Test
  public void testRestoreTagNamesNeverChange() {
    assertEquals("_PHOENIX_RESTORE_ID", Bytes.toString(SavedSystemCatalogRows.RESTORE_ID_TAG));
    assertEquals("_PHOENIX_RESTORE_ORIGIN",
      Bytes.toString(SavedSystemCatalogRows.RESTORE_ORIGIN_TAG));
  }
}
