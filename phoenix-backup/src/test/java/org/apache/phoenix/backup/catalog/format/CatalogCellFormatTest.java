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
package org.apache.phoenix.backup.catalog.format;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

public class CatalogCellFormatTest {

  private static final byte[] FAMILY = Bytes.toBytes("0");

  private static final Cell HEADER =
    new KeyValue(Bytes.toBytes("\0S\0T"), FAMILY, Bytes.toBytes("TABLE_SEQ_NUM"), 11L,
      KeyValue.Type.Put, new byte[] { (byte) 0x80, 0, 0, 0, 0, 0, 0, 2 });
  private static final Cell COLUMN = new KeyValue(Bytes.toBytes("t1\0S\0T\0NAME\0" + "0"), FAMILY,
    Bytes.toBytes("DATA_TYPE"), 12L, KeyValue.Type.Put, Bytes.toBytes("v"));
  private static final Cell LINK = new KeyValue(Bytes.toBytes("\0S\0T\0\0T_IDX_G"), FAMILY,
    Bytes.toBytes("LINK_TYPE"), 13L, KeyValue.Type.Put, new byte[] { 1 });

  @Test
  public void testTextHasOneLinePerCellWithKeyColumns() {
    assertEquals(
      "|S|T|| 0:TABLE_SEQ_NUM ts=11 type=Put value=\\x80\\x00\\x00\\x00\\x00\\x00\\x00\\x02\n"
        + "t1|S|T|NAME|0 0:DATA_TYPE ts=12 type=Put value=v\n"
        + "|S|T||T_IDX_G 0:LINK_TYPE ts=13 type=Put value=\\x01",
      CatalogCellFormat.toText(Arrays.asList(HEADER, COLUMN, LINK)));
  }

  @Test
  public void testBytesAfterTheFourthSeparatorBelongToColumnFamily() {
    Cell c = new KeyValue(Bytes.toBytes("\0S\0T\0C\0F\0X"), FAMILY, Bytes.toBytes("Q"), 1L,
      KeyValue.Type.Put, Bytes.toBytes("v"));

    assertEquals("|S|T|C|F\\x00X 0:Q ts=1 type=Put value=v",
      CatalogCellFormat.toText(Collections.singletonList(c)));
    assertEquals("F\\x00X",
      CatalogCellFormat.toJson(Collections.singletonList(c)).get(0).get("columnFamily").asText());
  }

  @Test
  public void testJsonHasOneObjectPerCell() {
    ArrayNode json = CatalogCellFormat.toJson(Arrays.asList(HEADER, COLUMN, LINK));
    assertEquals(3, json.size());

    JsonNode header = json.get(0);
    assertFieldOrder(header);
    assertTrue(header.get("tenantId").isNull());
    assertEquals("S", header.get("schema").asText());
    assertEquals("T", header.get("table").asText());
    assertTrue(header.get("columnName").isNull());
    assertTrue(header.get("columnFamily").isNull());
    assertEquals("TABLE_SEQ_NUM", header.get("qualifier").asText());
    assertEquals(11L, header.get("timestamp").asLong());
    assertEquals("Put", header.get("type").asText());
    assertEquals("\\x80\\x00\\x00\\x00\\x00\\x00\\x00\\x02", header.get("value").asText());

    JsonNode column = json.get(1);
    assertEquals("t1", column.get("tenantId").asText());
    assertEquals("NAME", column.get("columnName").asText());
    assertEquals("0", column.get("columnFamily").asText());

    JsonNode link = json.get(2);
    assertTrue(link.get("columnName").isNull());
    assertEquals("T_IDX_G", link.get("columnFamily").asText());
    assertEquals("\\x01", link.get("value").asText());
  }

  private static void assertFieldOrder(JsonNode node) {
    Iterator<String> names = node.fieldNames();
    for (String expected : new String[] { "tenantId", "schema", "table", "columnName",
      "columnFamily", "qualifier", "timestamp", "type", "value" }) {
      assertEquals(expected, names.next());
    }
  }
}
