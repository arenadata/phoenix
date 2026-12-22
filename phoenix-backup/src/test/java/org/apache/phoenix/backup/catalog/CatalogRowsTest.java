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
package org.apache.phoenix.backup.catalog;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.schema.types.PLong;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.SchemaUtil;
import org.junit.Test;

public class CatalogRowsTest {

  private static final byte[] FAMILY = Bytes.toBytes("0");
  private static final byte[] SEQ_NUM = Bytes.toBytes("TABLE_SEQ_NUM");

  @Test
  public void testObjectScanRange() {
    ObjectRef r = ObjectRef.of(null, "S", "ORDERS");
    Scan s = CatalogRows.objectScan(r);

    assertArrayEquals(SchemaUtil.getTableKey(null, "S", "ORDERS"), s.getStartRow());
    assertArrayEquals(ByteUtil.concat(r.catalogKey(), new byte[] { 1 }), s.getStopRow());
    assertEquals(1, s.getMaxVersions());
  }

  @Test
  public void testCatalogKeyWithTenantAndNoSchema() {
    assertArrayEquals(Bytes.toBytes("t1\0\0V"), ObjectRef.of("t1", null, "V").catalogKey());
  }

  @Test
  public void testObjectRefValueSemantics() {
    ObjectRef a = ObjectRef.of(null, "S", "T");

    assertEquals(a, ObjectRef.of(null, "S", "T"));
    assertEquals(a.hashCode(), ObjectRef.of(null, "S", "T").hashCode());
    assertNotEquals(a, ObjectRef.of("t1", "S", "T"));
    assertNotEquals(a, ObjectRef.of(null, "S", "T_X"));
    assertEquals("S.T", a.getFullName());
    assertEquals("T", ObjectRef.of(null, null, "T").getFullName());
    assertEquals("S.T", a.toString());
    assertEquals("t1:S.T", ObjectRef.of("t1", "S", "T").toString());
  }

  @Test
  public void testHeaderLongReadsHeaderRowOnly() {
    ObjectRef r = ObjectRef.of(null, "S", "T");
    byte[] columnRow = ByteUtil.concat(r.catalogKey(), new byte[] { 0 }, Bytes.toBytes("ID"));
    List<Cell> cells =
      Arrays.asList(new KeyValue(columnRow, FAMILY, SEQ_NUM, 1L, PLong.INSTANCE.toBytes(99L)),
        new KeyValue(r.catalogKey(), FAMILY, SEQ_NUM, 1L, PLong.INSTANCE.toBytes(7L)));

    assertEquals(Long.valueOf(7L), CatalogRows.headerLong(cells, r, "TABLE_SEQ_NUM"));
    assertNull(CatalogRows.headerLong(cells, r, "LAST_DDL_TIMESTAMP"));
    assertNull(CatalogRows.headerLong(cells, ObjectRef.of(null, "S", "OTHER"), "TABLE_SEQ_NUM"));
  }

  @Test
  public void testHeaderBytesReadsHeaderRowOnly() {
    ObjectRef r = ObjectRef.of(null, "S", "T_IDX");
    byte[] state = Bytes.toBytes("INDEX_STATE");
    List<Cell> cells = Arrays.asList(
      new KeyValue(r.catalogKey(), FAMILY, state, 1L, KeyValue.Type.Put, Bytes.toBytes("a")),
      new KeyValue(Bytes.toBytes("\0S\0T_IDX\0C\0"), FAMILY, state, 1L, KeyValue.Type.Put,
        Bytes.toBytes("x")));

    assertArrayEquals(Bytes.toBytes("a"), CatalogRows.headerBytes(cells, r, "INDEX_STATE"));
    assertNull(CatalogRows.headerBytes(cells, r, "TABLE_SEQ_NUM"));
    assertNull(CatalogRows.headerBytes(Collections.emptyList(), r, "INDEX_STATE"));
  }

  @Test
  public void testCellsOfSkipsTablesWithTheSamePrefix() {
    ObjectRef table = ObjectRef.of(null, "S", "T");
    Cell header = new KeyValue(table.catalogKey(), FAMILY, SEQ_NUM, new byte[] { 1 });
    Cell column = new KeyValue(Bytes.add(table.catalogKey(), Bytes.toBytes("\0ID")), FAMILY,
      SEQ_NUM, new byte[] { 2 });
    Cell other = new KeyValue(ObjectRef.of(null, "S", "T_X").catalogKey(), FAMILY, SEQ_NUM,
      new byte[] { 3 });

    assertEquals(Arrays.asList(header, column),
      CatalogRows.cellsOf(Arrays.asList(header, column, other), table));
  }

  @Test
  public void testIndexLinkNames() {
    ObjectRef r = ObjectRef.of(null, "S", "T");
    byte[] linkType = Bytes.toBytes("LINK_TYPE");
    List<Cell> cells = Arrays.asList(
      new KeyValue(r.catalogKey(), FAMILY, SEQ_NUM, 1L, KeyValue.Type.Put, new byte[8]),
      // counter row but no LINK_TYPE
      new KeyValue(Bytes.toBytes("\u0000S\u0000T\u0000\u00000"), FAMILY,
        Bytes.toBytes("QUALIFIER_COUNTER"), 1L, KeyValue.Type.Put, new byte[4]),
      new KeyValue(Bytes.toBytes("\0S\0T\0\0T_IDX_G"), FAMILY, linkType, 1L, KeyValue.Type.Put,
        new byte[] { 1 }),
      new KeyValue(Bytes.toBytes("\0S\0T\0\0T_IDX_L"), FAMILY, linkType, 1L, KeyValue.Type.Put,
        new byte[] { 1 }),
      // link of another type (PHYSICAL_TABLE) is not an index
      new KeyValue(Bytes.toBytes("\0S\0T\0\0S.OTHER"), FAMILY, linkType, 1L, KeyValue.Type.Put,
        new byte[] { 2 }),
      // column row of the table and row of another table
      new KeyValue(Bytes.toBytes("\u0000S\u0000T\u0000NAME\u00000"), FAMILY, linkType, 1L,
        KeyValue.Type.Put, new byte[] { 1 }),
      new KeyValue(Bytes.toBytes("\0S\0T2\0\0T2_IDX"), FAMILY, linkType, 1L, KeyValue.Type.Put,
        new byte[] { 1 }));

    assertEquals(new HashSet<>(Arrays.asList("T_IDX_G", "T_IDX_L")),
      CatalogRows.indexLinkNames(cells, r));
  }
}
