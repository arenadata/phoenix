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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.COLUMN_DEF_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.COLUMN_QUALIFIER_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.COLUMN_QUALIFIER_COUNTER_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.DATA_TABLE_NAME_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.IS_NAMESPACE_MAPPED_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LAST_DDL_TIMESTAMP_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LINK_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.PENDING_DISABLE_COUNT_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.PHYSICAL_TABLE_NAME_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_SEQ_NUM_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_TYPE_BYTES;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.schema.types.PBoolean;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.schema.types.PLong;
import org.junit.Test;

public class CatalogRowRewriterTest {

  private static final byte[] EMPTY_COLUMN = Bytes.toBytes("_0");
  private static final byte[] X = Bytes.toBytes("x");
  private static final byte[] SEQ_NUM_2 = PLong.INSTANCE.toBytes(2L);
  private static final byte[] SEQ_NUM_0 = PLong.INSTANCE.toBytes(0L);
  private static final byte[] COUNTER_18 = PInteger.INSTANCE.toBytes(18);
  private static final byte[] QUALIFIER_11 = new byte[] { (byte) 0x80, 0x0B };
  private static final byte[] PENDING_0 = Bytes.toBytes(0L);
  private static final byte INDEX_TABLE = 1;
  private static final byte PHYSICAL_TABLE = 2;
  private static final byte[] NOT_MAPPED = PBoolean.INSTANCE.toBytes(false);
  private static final byte[] MAPPED = PBoolean.INSTANCE.toBytes(true);

  private final NameMapper nameMapper = mapping();

  @Test
  public void testRowKeysCarryTheTargetName() {
    List<Mutation> rows = CatalogRowRewriter.rewrite(tableCells(), nameMapper);
    assertEquals(5, rows.size());
    assertArrayEquals(ObjectRef.of(null, "SALES_NEW", "ORDERS_COPY").catalogKey(),
      rows.get(0).getRow());
    for (Mutation row : rows) {
      assertTrue(Bytes.toStringBinary(row.getRow()), Bytes.startsWith(row.getRow(),
        ObjectRef.of(null, "SALES_NEW", "ORDERS_COPY").catalogKey()));
    }
  }

  @Test
  public void testOneRowPerKeyInKeyOrderWhateverTheInputOrder() {
    List<Cell> shuffled = new ArrayList<>(tableCells());
    Collections.reverse(shuffled);
    List<Mutation> rows = CatalogRowRewriter.rewrite(shuffled, nameMapper);
    assertEquals(keys(CatalogRowRewriter.rewrite(tableCells(), nameMapper)), keys(rows));
    for (int i = 1; i < rows.size(); i++) {
      assertTrue(keys(rows).toString(),
        Bytes.compareTo(rows.get(i - 1).getRow(), rows.get(i).getRow()) < 0);
    }
  }

  @Test
  public void testColumnRowsKeepColumnNameAndFamily() {
    assertNotNull(row(CatalogRowRewriter.rewrite(tableCells(), nameMapper),
      key("SALES_NEW", "ORDERS_COPY", "NAME", "0")));
    assertNotNull(row(CatalogRowRewriter.rewrite(tableCells(), nameMapper),
      key("SALES_NEW", "ORDERS_COPY", "", "0")));
    List<Mutation> index = CatalogRowRewriter.rewrite(globalIndexCells(), nameMapper);
    assertNotNull(row(index, key("SALES_NEW", "ORDERS_COPY_ORDERS_IDX_G", "0:CUSTOMER", "")));
    assertNotNull(row(index, key("SALES_NEW", "ORDERS_COPY_ORDERS_IDX_G", "0:AMOUNT", "0")));
  }

  @Test
  public void testRestoreTagsAreNotCloned() {
    List<Cell> cells = new ArrayList<>(tableCells());
    byte[] header = ObjectRef.of(null, "SALES", "ORDERS").catalogKey();
    for (String tag : Arrays.asList("_PHOENIX_RESTORE_ID", "_PHOENIX_RESTORE_ORIGIN")) {
      cells.add(new KeyValue(header, Bytes.toBytes("0"), Bytes.toBytes(tag), X));
    }

    for (Mutation row : CatalogRowRewriter.rewrite(cells, nameMapper)) {
      for (List<Cell> family : row.getFamilyCellMap().values()) {
        for (Cell cell : family) {
          String qualifier = Bytes.toString(CellUtil.cloneQualifier(cell));
          assertFalse(qualifier, qualifier.startsWith("_PHOENIX_RESTORE"));
        }
      }
    }
  }

  @Test
  public void testIndexLinkRowNamesTheTargetIndex() {
    List<Mutation> rows = CatalogRowRewriter.rewrite(tableCells(), nameMapper);
    assertNotNull(row(rows, key("SALES_NEW", "ORDERS_COPY", "", "ORDERS_COPY_ORDERS_IDX_G")));
    assertNotNull(row(rows, key("SALES_NEW", "ORDERS_COPY", "", "ORDERS_COPY_ORDERS_IDX_L")));
  }

  @Test
  public void testPhysicalLinkRowNamesTheTargetPhysicalTable() {
    List<Mutation> rows = CatalogRowRewriter.rewrite(localIndexCells(), nameMapper);
    assertNotNull(
      row(rows, key("SALES_NEW", "ORDERS_COPY_ORDERS_IDX_L", "", "SALES_NEW.ORDERS_COPY")));
  }

  @Test
  public void testDataTableNameMappedOnEveryRow() {
    List<Mutation> rows =
      new ArrayList<>(CatalogRowRewriter.rewrite(globalIndexCells(), nameMapper));
    rows.addAll(CatalogRowRewriter.rewrite(localIndexCells(), nameMapper));
    int seen = 0;
    for (Mutation row : rows) {
      for (Cell c : row.get(TABLE_FAMILY_BYTES, DATA_TABLE_NAME_BYTES)) {
        assertEquals("ORDERS_COPY", Bytes.toString(CellUtil.cloneValue(c)));
        seen++;
      }
    }
    assertEquals(4, seen);
  }

  @Test
  public void testOtherValuesAreByteIdentical() {
    List<Mutation> table = CatalogRowRewriter.rewrite(tableCells(), nameMapper);
    assertArrayEquals(SEQ_NUM_2,
      value(row(table, key("SALES_NEW", "ORDERS_COPY", "", "")), TABLE_SEQ_NUM_BYTES));
    assertArrayEquals(COUNTER_18,
      value(row(table, key("SALES_NEW", "ORDERS_COPY", "", "0")), COLUMN_QUALIFIER_COUNTER_BYTES));
    assertArrayEquals(QUALIFIER_11,
      value(row(table, key("SALES_NEW", "ORDERS_COPY", "NAME", "0")), COLUMN_QUALIFIER_BYTES));
    assertArrayEquals(X,
      value(row(table, key("SALES_NEW", "ORDERS_COPY", "NAME", "0")), EMPTY_COLUMN));
    List<Mutation> index = CatalogRowRewriter.rewrite(globalIndexCells(), nameMapper);
    Mutation header = row(index, key("SALES_NEW", "ORDERS_COPY_ORDERS_IDX_G", "", ""));
    assertArrayEquals(PENDING_0, value(header, PENDING_DISABLE_COUNT_BYTES));
    assertArrayEquals(SEQ_NUM_0, value(header, TABLE_SEQ_NUM_BYTES));
    assertArrayEquals(Bytes.toBytes("CUSTOMER"),
      value(row(index, key("SALES_NEW", "ORDERS_COPY_ORDERS_IDX_G", "0:CUSTOMER", "")),
        COLUMN_DEF_BYTES));
  }

  @Test
  public void testNamespaceFlagFollowsTheCluster() {
    NameMapper mapped = mapping(true);
    List<Mutation> table = CatalogRowRewriter.rewrite(tableCells(), mapped);
    assertArrayEquals(MAPPED,
      value(row(table, key("SALES_NEW", "ORDERS_COPY", "", "")), IS_NAMESPACE_MAPPED_BYTES));
    List<Mutation> index = CatalogRowRewriter.rewrite(globalIndexCells(), mapped);
    assertArrayEquals(MAPPED, value(
      row(index, key("SALES_NEW", "ORDERS_COPY_ORDERS_IDX_G", "", "")), IS_NAMESPACE_MAPPED_BYTES));
    assertArrayEquals(NOT_MAPPED, value(row(CatalogRowRewriter.rewrite(tableCells(), nameMapper),
      key("SALES_NEW", "ORDERS_COPY", "", "")), IS_NAMESPACE_MAPPED_BYTES));
  }

  @Test
  public void testMissingNamespaceFlagIsAddedToHeaderRowsOnly() {
    List<Cell> cells = new ArrayList<>(tableCells());
    cells.removeIf(c -> Bytes.equals(CellUtil.cloneQualifier(c), IS_NAMESPACE_MAPPED_BYTES));

    List<Mutation> table = CatalogRowRewriter.rewrite(cells, mapping(true));

    assertArrayEquals(MAPPED,
      value(row(table, key("SALES_NEW", "ORDERS_COPY", "", "")), IS_NAMESPACE_MAPPED_BYTES));
    assertTrue(row(table, key("SALES_NEW", "ORDERS_COPY", "NAME", "0"))
      .get(TABLE_FAMILY_BYTES, IS_NAMESPACE_MAPPED_BYTES).isEmpty());
  }

  @Test
  public void testPhysicalTableNameIsNotCopied() {
    // finished transform leaves the new HBase table name in PHYSICAL_TABLE_NAME, without the
    // schema. The clone HBase tables have the clone names, which Phoenix uses without it
    NameMapper transformed = mapping(false, "SALES.ORDERS_1");
    List<Cell> table = new ArrayList<>(tableCells());
    table.add(cell(key("SALES", "ORDERS", "", ""), PHYSICAL_TABLE_NAME_BYTES, bytes("ORDERS_1")));
    Mutation header = CatalogRowRewriter.rewrite(table, transformed).get(0);
    assertTrue(header.get(TABLE_FAMILY_BYTES, PHYSICAL_TABLE_NAME_BYTES).isEmpty());

    List<Cell> index = new ArrayList<>(globalIndexCells());
    index.add(
      cell(key("SALES", "ORDERS_IDX_G", "", ""), PHYSICAL_TABLE_NAME_BYTES, bytes("ORDERS_IDX_G")));
    header = CatalogRowRewriter.rewrite(index, transformed).get(0);
    assertTrue(header.get(TABLE_FAMILY_BYTES, PHYSICAL_TABLE_NAME_BYTES).isEmpty());
  }

  @Test
  public void testEveryCellHasTheLatestTimestamp() {
    for (Mutation row : allRows()) {
      for (Cell c : cells(row)) {
        assertEquals(HConstants.LATEST_TIMESTAMP, c.getTimestamp());
      }
    }
  }

  @Test
  public void testLastDdlTimestampDropped() {
    for (Mutation row : allRows()) {
      assertTrue(row.get(TABLE_FAMILY_BYTES, LAST_DDL_TIMESTAMP_BYTES).isEmpty());
    }
  }

  @Test
  public void testNoCellLost() {
    // each fixture object has one LAST_DDL_TIMESTAMP cell
    assertEquals(tableCells().size() - 1,
      countCells(CatalogRowRewriter.rewrite(tableCells(), nameMapper)));
    assertEquals(globalIndexCells().size() - 1,
      countCells(CatalogRowRewriter.rewrite(globalIndexCells(), nameMapper)));
  }

  @Test
  public void testExtractIndexLinks() {
    List<Mutation> rows = CatalogRowRewriter.rewrite(tableCells(), nameMapper);
    Map<String, Put> links = CatalogRowRewriter.extractIndexLinks(rows);
    assertEquals(
      new TreeSet<>(Arrays.asList("ORDERS_COPY_ORDERS_IDX_G", "ORDERS_COPY_ORDERS_IDX_L")),
      new TreeSet<>(links.keySet()));
    assertArrayEquals(key("SALES_NEW", "ORDERS_COPY", "", "ORDERS_COPY_ORDERS_IDX_G"),
      links.get("ORDERS_COPY_ORDERS_IDX_G").getRow());
    assertEquals(3, rows.size());
    for (Mutation row : rows) {
      assertTrue(row.get(TABLE_FAMILY_BYTES, LINK_TYPE_BYTES).isEmpty());
    }
    // the qualifier counter row has a family too, but is not a link
    assertNotNull(row(rows, key("SALES_NEW", "ORDERS_COPY", "", "0")));
  }

  @Test
  public void testParentHeader() {
    Put put = CatalogRowRewriter.indexParentRow(ObjectRef.of(null, "SALES_NEW", "ORDERS_COPY"), 2);
    assertArrayEquals(ObjectRef.of(null, "SALES_NEW", "ORDERS_COPY").catalogKey(), put.getRow());
    List<Cell> cells = cells(put);
    assertEquals(1, cells.size());

    Cell c = cells.get(0);
    assertArrayEquals(TABLE_FAMILY_BYTES, CellUtil.cloneFamily(c));
    assertArrayEquals(TABLE_SEQ_NUM_BYTES, CellUtil.cloneQualifier(c));
    assertArrayEquals(SEQ_NUM_2, CellUtil.cloneValue(c));
    assertEquals(HConstants.LATEST_TIMESTAMP, c.getTimestamp());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testCellOfUnmappedObjectRejected() {
    CatalogRowRewriter.rewrite(
      Collections.singletonList(cell(key("SALES", "OTHER", "", ""), TABLE_TYPE_BYTES, bytes("u"))),
      nameMapper);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testUnexpectedLinkTypeRejected() {
    byte[] row = key("SALES", "ORDERS", "", "SALES.PARENT");
    CatalogRowRewriter
      .rewrite(Collections.singletonList(cell(row, LINK_TYPE_BYTES, new byte[] { 3 })), nameMapper);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testLinkToUnmappedIndexRejected() {
    byte[] row = key("SALES", "ORDERS", "", "ORDERS_IDX_OTHER");
    CatalogRowRewriter.rewrite(
      Collections.singletonList(cell(row, LINK_TYPE_BYTES, new byte[] { INDEX_TABLE })),
      nameMapper);
  }

  private static List<Cell> tableCells() {
    byte[] header = key("SALES", "ORDERS", "", "");
    byte[] counter = key("SALES", "ORDERS", "", "0");
    byte[] name = key("SALES", "ORDERS", "NAME", "0");
    byte[] linkG = key("SALES", "ORDERS", "", "ORDERS_IDX_G");
    byte[] linkL = key("SALES", "ORDERS", "", "ORDERS_IDX_L");
    return Arrays.asList(cell(header, EMPTY_COLUMN, X), cell(header, TABLE_TYPE_BYTES, bytes("u")),
      cell(header, TABLE_SEQ_NUM_BYTES, SEQ_NUM_2),
      cell(header, IS_NAMESPACE_MAPPED_BYTES, NOT_MAPPED),
      cell(header, LAST_DDL_TIMESTAMP_BYTES, PLong.INSTANCE.toBytes(1765700000000L)),
      cell(counter, EMPTY_COLUMN, X), cell(counter, COLUMN_QUALIFIER_COUNTER_BYTES, COUNTER_18),
      cell(name, EMPTY_COLUMN, X), cell(name, COLUMN_QUALIFIER_BYTES, QUALIFIER_11),
      cell(linkG, EMPTY_COLUMN, X), cell(linkG, LINK_TYPE_BYTES, new byte[] { INDEX_TABLE }),
      cell(linkG, TABLE_SEQ_NUM_BYTES, SEQ_NUM_2), cell(linkL, EMPTY_COLUMN, X),
      cell(linkL, LINK_TYPE_BYTES, new byte[] { INDEX_TABLE }),
      cell(linkL, TABLE_SEQ_NUM_BYTES, SEQ_NUM_2));
  }

  private static List<Cell> globalIndexCells() {
    byte[] header = key("SALES", "ORDERS_IDX_G", "", "");
    byte[] key = key("SALES", "ORDERS_IDX_G", "0:CUSTOMER", "");
    byte[] covered = key("SALES", "ORDERS_IDX_G", "0:AMOUNT", "0");
    return Arrays.asList(cell(header, EMPTY_COLUMN, X), cell(header, TABLE_TYPE_BYTES, bytes("i")),
      cell(header, DATA_TABLE_NAME_BYTES, bytes("ORDERS")),
      cell(header, TABLE_SEQ_NUM_BYTES, SEQ_NUM_0),
      cell(header, PENDING_DISABLE_COUNT_BYTES, PENDING_0),
      cell(header, IS_NAMESPACE_MAPPED_BYTES, NOT_MAPPED),
      cell(header, LAST_DDL_TIMESTAMP_BYTES, PLong.INSTANCE.toBytes(1765700000001L)),
      cell(key, EMPTY_COLUMN, X), cell(key, DATA_TABLE_NAME_BYTES, bytes("ORDERS")),
      cell(key, COLUMN_DEF_BYTES, bytes("CUSTOMER")), cell(covered, EMPTY_COLUMN, X),
      cell(covered, DATA_TABLE_NAME_BYTES, bytes("ORDERS")),
      cell(covered, COLUMN_QUALIFIER_BYTES, QUALIFIER_11));
  }

  private static List<Cell> localIndexCells() {
    byte[] header = key("SALES", "ORDERS_IDX_L", "", "");
    byte[] link = key("SALES", "ORDERS_IDX_L", "", "SALES.ORDERS");
    return Arrays.asList(cell(header, EMPTY_COLUMN, X), cell(header, TABLE_TYPE_BYTES, bytes("i")),
      cell(header, DATA_TABLE_NAME_BYTES, bytes("ORDERS")), cell(link, EMPTY_COLUMN, X),
      cell(link, LINK_TYPE_BYTES, new byte[] { PHYSICAL_TABLE }),
      cell(link, TABLE_SEQ_NUM_BYTES, SEQ_NUM_2));
  }

  private List<Mutation> allRows() {
    List<Mutation> rows = new ArrayList<>(CatalogRowRewriter.rewrite(tableCells(), nameMapper));
    rows.addAll(CatalogRowRewriter.rewrite(globalIndexCells(), nameMapper));
    rows.addAll(CatalogRowRewriter.rewrite(localIndexCells(), nameMapper));
    return rows;
  }

  private static NameMapper mapping() {
    return mapping(false);
  }

  private static NameMapper mapping(boolean namespaceMapped) {
    return mapping(namespaceMapped, "SALES.ORDERS");
  }

  private static NameMapper mapping(boolean namespaceMapped, String tablePhysical) {
    Manifest m = new Manifest();
    m.setObjects(Arrays.asList(object(1, ObjectKind.TABLE, "ORDERS", null, null, tablePhysical),
      object(2, ObjectKind.INDEX, "ORDERS_IDX_G", "GLOBAL", 1, "SALES.ORDERS_IDX_G"),
      object(3, ObjectKind.INDEX, "ORDERS_IDX_L", "LOCAL", 1, tablePhysical)));
    try {
      return NameMapper.build(m, "SALES.ORDERS", "SALES_NEW.ORDERS_COPY", Collections.emptyMap(),
        namespaceMapped);
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static BackupObject object(int id, ObjectKind kind, String name, String indexType,
    Integer parentId, String physical) {
    BackupObject o = new BackupObject();
    o.setId(id);
    o.setSchema("SALES");
    o.setName(name);
    o.setType(kind);
    o.setIndexType(indexType);
    o.setParentId(parentId);
    o.setPhysicalTable(physical);
    return o;
  }

  private static byte[] key(String schema, String name, String column, String family) {
    byte[] table = ObjectRef.of(null, schema, name).catalogKey();
    if (column.isEmpty() && family.isEmpty()) {
      return table;
    }
    byte[] withColumn = Bytes.add(table, new byte[] { 0 }, bytes(column));
    return family.isEmpty() ? withColumn : Bytes.add(withColumn, new byte[] { 0 }, bytes(family));
  }

  private static Cell cell(byte[] row, byte[] qualifier, byte[] value) {
    return new KeyValue(row, TABLE_FAMILY_BYTES, qualifier, 1765700000000L, value);
  }

  private static byte[] bytes(String s) {
    return Bytes.toBytes(s);
  }

  private static Mutation row(List<Mutation> rows, byte[] key) {
    for (Mutation row : rows) {
      if (Bytes.equals(row.getRow(), key)) {
        return row;
      }
    }
    return null;
  }

  private static byte[] value(Mutation row, byte[] qualifier) {
    assertNotNull("no row", row);
    List<Cell> cells = row.get(TABLE_FAMILY_BYTES, qualifier);
    assertEquals(Bytes.toString(qualifier), 1, cells.size());
    return CellUtil.cloneValue(cells.get(0));
  }

  private static List<Cell> cells(Mutation row) {
    List<Cell> cells = new ArrayList<>();
    for (List<Cell> family : row.getFamilyCellMap().values()) {
      cells.addAll(family);
    }
    return cells;
  }

  private static int countCells(List<Mutation> rows) {
    int n = 0;
    for (Mutation row : rows) {
      n += cells(row).size();
    }
    return n;
  }

  private static List<String> keys(List<Mutation> rows) {
    List<String> keys = new ArrayList<>();
    for (Mutation row : rows) {
      keys.add(Bytes.toStringBinary(row.getRow()));
    }
    assertFalse(keys.isEmpty());
    return keys;
  }
}
