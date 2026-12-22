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
package org.apache.phoenix.backup.restore.planner;

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;
import static org.junit.Assert.assertEquals;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.model.ObjectRef;
import org.junit.Test;

public class PhoenixTableDefinitionTest {

  private static final ObjectRef ORDERS = ObjectRef.of(null, "SALES", "ORDERS");

  @Test
  public void testChangedColumnsAreReturned() {
    PhoenixTableDefinition saved = definition(column("AGE", 1), column("CITY", 1), column("ID", 1));
    PhoenixTableDefinition live =
      definition(column("CITY", 2), column("ID", 1), column("PHONE", 1));

    assertEquals(
      Arrays.asList("SALES.ORDERS column \"0\".\"AGE\": dropped since backup",
        "SALES.ORDERS column \"0\".\"CITY\": definition changed",
        "SALES.ORDERS column \"0\".\"PHONE\": added since backup"),
      saved.compareColumns(live, "SALES.ORDERS"));
  }

  @Test
  public void testChangedPropertiesAreReturned() {
    PhoenixTableDefinition saved =
      definition(property("SALT_BUCKETS", 4), property("TABLE_SEQ_NUM", 1));
    PhoenixTableDefinition live =
      definition(property("SALT_BUCKETS", 8), property("TABLE_SEQ_NUM", 2));

    assertEquals(Collections.singletonList("SALES.ORDERS table property SALT_BUCKETS changed"),
      saved.compareTableProperties(live, "SALES.ORDERS"));
  }

  @Test
  public void testCopyWithWrongDefinitionIsReported() {
    PhoenixTableDefinition saved = definition(column("AGE", 1), column("CITY", 1), column("ID", 1),
      property("SALT_BUCKETS", 4));
    PhoenixTableDefinition copy =
      definition(column("CITY", 2), column("ID", 1), property("SALT_BUCKETS", 8));

    assertEquals(
      Arrays.asList("COPY column \"0\".\"AGE\" is missing",
        "COPY column \"0\".\"CITY\" has wrong COLUMN_SIZE", "COPY has wrong SALT_BUCKETS"),
      saved.compareCopy(copy, "COPY"));
  }

  @Test
  public void testCopyCanHaveOtherNamesAndMoreColumns() {
    PhoenixTableDefinition saved = definition(column("ID", 1), property("DATA_TABLE_NAME", 1),
      property("PHYSICAL_TABLE_NAME", 1), property("TABLE_SEQ_NUM", 1));
    PhoenixTableDefinition copy = definition(column("ID", 1), column("ADDED", 1),
      property("DATA_TABLE_NAME", 2), property("TABLE_SEQ_NUM", 2));

    assertEquals(Collections.emptyList(), saved.compareCopy(copy, "COPY"));
  }

  @Test
  public void testNewSchemaIdIsNotADifference() {
    PhoenixTableDefinition saved = definition(property("EXTERNAL_SCHEMA_ID", 1));
    PhoenixTableDefinition copy = definition(property("EXTERNAL_SCHEMA_ID", 2));

    assertEquals(Collections.emptyList(), saved.compareCopy(copy, "COPY"));
    assertEquals(Collections.emptyList(), saved.compareTableProperties(copy, "SALES.ORDERS"));
  }

  private static PhoenixTableDefinition definition(Cell... cells) {
    List<Cell> rows = Arrays.asList(cells);
    return new PhoenixTableDefinition(ORDERS, rows);
  }

  private static Cell column(String name, int size) {
    byte[] row = Bytes.add(ORDERS.catalogKey(), Bytes.toBytes("\0" + name + "\0" + "0"));
    return new KeyValue(row, TABLE_FAMILY_BYTES, Bytes.toBytes("COLUMN_SIZE"), Bytes.toBytes(size));
  }

  private static Cell property(String name, int value) {
    return new KeyValue(ORDERS.catalogKey(), TABLE_FAMILY_BYTES, Bytes.toBytes(name),
      Bytes.toBytes(value));
  }
}
