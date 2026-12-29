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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.sql.DriverManager;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.restore.PhoenixMetadataRemover;
import org.apache.phoenix.end2end.ParallelStatsDisabledIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.TableNotFoundException;
import org.junit.Test;
import org.junit.experimental.categories.Category;

@Category(ParallelStatsDisabledTest.class)
public class PhoenixMetadataRemoverIT extends ParallelStatsDisabledIT {

  @Test
  public void removesCatalogOnlyAndRefusesMissingTable() throws Exception {
    ObjectRef ref = ObjectRef.of(null, generateUniqueName(), generateUniqueName());
    String name = ref.getFullName();
    try (PhoenixConnection conn = connect()) {
      List<String> indexes = BackupFixtures.createTableWithAllIndexes(conn, name, 200);
      PTable table = conn.getTableNoCache(name);
      Set<TableName> physical = new HashSet<>();
      physical.add(TableName.valueOf(table.getPhysicalName().getString()));
      for (String index : indexes) {
        physical.add(TableName.valueOf(conn.getTableNoCache(index).getPhysicalName().getString()));
      }
      assertEquals(4, physical.size());
      PhoenixMetadataRemover remover = new PhoenixMetadataRemover(conn);
      remover.remove(ref, table.getTimeStamp());
      assertThrows(TableNotFoundException.class, () -> conn.getTableNoCache(name));
      for (String index : indexes) {
        assertThrows(TableNotFoundException.class, () -> conn.getTableNoCache(index));
      }
      BackupException e =
        assertThrows(BackupException.class, () -> remover.remove(ref, table.getTimeStamp()));
      assertEquals(BackupErrorCode.CONFLICT, e.getCode());
      for (TableName tn : physical) {
        assertTrue(getUtility().getAdmin().tableExists(tn));
      }
      try (
        Table data = getUtility().getConnection()
          .getTable(TableName.valueOf(table.getPhysicalName().getString()));
        ResultScanner scan = data.getScanner(
          new Scan().addFamily(table.getColumnFamilies().get(0).getName().getBytes()))) {
        int count = 0;
        while (scan.next() != null) {
          count++;
        }
        assertEquals(200, count);
      }
    }
  }

  @Test
  public void dropsTableAfterItsIndexWasDropped() throws Exception {
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      for (int i = 0; i < 10; i++) {
        String name = generateUniqueName(), index = generateUniqueName();
        sql.execute("CREATE TABLE " + name + " (ID INTEGER PRIMARY KEY, V VARCHAR)");
        sql.execute("CREATE INDEX " + index + " ON " + name + " (V)");
        sql.execute("DROP INDEX " + index + " ON " + name);
        long timestamp = conn.getTableNoCache(name).getTimeStamp();
        new PhoenixMetadataRemover(conn).remove(ObjectRef.of(null, null, name), timestamp);
        assertThrows(TableNotFoundException.class, () -> conn.getTableNoCache(name));
      }
    }
  }

  @Test
  public void refusesStaleTimestamp() throws Exception {
    String name = generateUniqueName();
    try (PhoenixConnection conn = connect(); Statement sql = conn.createStatement()) {
      sql.execute("CREATE TABLE " + name + " (ID INTEGER PRIMARY KEY)");
      long timestamp = conn.getTableNoCache(name).getTimeStamp();
      sql.execute("ALTER TABLE " + name + " ADD V VARCHAR");
      PhoenixMetadataRemover remover = new PhoenixMetadataRemover(conn);
      BackupException e = assertThrows(BackupException.class,
        () -> remover.remove(ObjectRef.of(null, null, name), timestamp));
      assertEquals(BackupErrorCode.CONFLICT, e.getCode());
      assertEquals("V",
        conn.getTableNoCache(name).getColumnForColumnName("V").getName().getString());
    }
  }

  private static PhoenixConnection connect() throws Exception {
    return DriverManager.getConnection(getUrl()).unwrap(PhoenixConnection.class);
  }
}
