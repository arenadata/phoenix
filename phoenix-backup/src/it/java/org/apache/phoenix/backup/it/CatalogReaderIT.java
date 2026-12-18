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
package org.apache.phoenix.backup.it;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.catalog.CatalogReader;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.catalog.LiveCatalogReader;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.end2end.ParallelStatsDisabledIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.SchemaUtil;
import org.junit.Test;
import org.junit.experimental.categories.Category;

@Category(ParallelStatsDisabledTest.class)
public class CatalogReaderIT extends ParallelStatsDisabledIT {

  @Test
  public void testRowsExcludeTablesWithSamePrefix() throws Exception {
    String schema = generateUniqueName();
    String table = generateUniqueName();
    ObjectRef ref = ObjectRef.of(null, schema, table);
    ObjectRef prefixed = ObjectRef.of(null, schema, table + "_X");
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      BackupFixtures.createTable(conn, ref.getFullName(), 10);
      BackupFixtures.createTable(conn, prefixed.getFullName(), 10);
    }
    byte[] key = ref.catalogKey();
    byte[] childPrefix = ByteUtil.concat(key, new byte[] { 0 });
    List<Cell> cells = liveRows(ref);
    assertFalse(cells.isEmpty());
    boolean sawHeader = false;
    for (Cell c : cells) {
      byte[] row = CellUtil.cloneRow(c);
      sawHeader |= Bytes.equals(row, key);
      assertTrue(Bytes.toStringBinary(row),
        Bytes.equals(row, key) || Bytes.startsWith(row, childPrefix));
      assertFalse(Bytes.toStringBinary(row), Bytes.startsWith(row, prefixed.catalogKey()));
    }
    assertTrue("header row missing", sawHeader);
    assertFalse(liveRows(prefixed).isEmpty());
  }

  @Test
  public void testHeaderValuesMatchPTable() throws Exception {
    String fullName = SchemaUtil.getTableName(generateUniqueName(), generateUniqueName());
    PTable table;
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      BackupFixtures.createTable(conn, fullName, 10);
      table = PhoenixRuntime.getTable(conn, fullName);
    }
    ObjectRef ref =
      ObjectRef.of(null, table.getSchemaName().getString(), table.getTableName().getString());
    List<Cell> cells = liveRows(ref);
    assertEquals(Long.valueOf(table.getSequenceNumber()),
      CatalogRows.headerLong(cells, ref, "TABLE_SEQ_NUM"));
    assertEquals(table.getLastDDLTimestamp(),
      CatalogRows.headerLong(cells, ref, "LAST_DDL_TIMESTAMP"));
  }

  private static List<Cell> liveRows(ObjectRef ref) throws Exception {
    TableName catalog = SchemaUtil.getPhysicalTableName(
      PhoenixDatabaseMetaData.SYSTEM_CATALOG_NAME_BYTES, getUtility().getConfiguration());
    try (CatalogReader reader = new LiveCatalogReader(getUtility().getConnection(), catalog)) {
      return reader.rowsOf(ref);
    }
  }
}
