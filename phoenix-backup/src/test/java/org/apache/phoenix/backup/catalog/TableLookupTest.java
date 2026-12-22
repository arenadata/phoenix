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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.TableNotFoundException;
import org.junit.Test;

public class TableLookupTest {
  private final PhoenixConnection connection = mock(PhoenixConnection.class);
  private final String name = "Sales.Orders";

  @Test
  public void onlyLookupAllowsCachedMetadata() throws SQLException {
    PTable cached = mock(PTable.class);
    PTable fresh = mock(PTable.class);
    when(connection.getTable(name)).thenReturn(cached);

    // Phoenix answers this from the connection cache if the server has nothing newer
    when(connection.getTableNoCache(name)).thenReturn(cached);
    when(connection.getTableFromServerNoCache(Bytes.toBytes("Sales"), Bytes.toBytes("Orders")))
      .thenReturn(fresh);

    assertSame(cached, TableLookup.lookup(connection, name));
    assertSame(fresh, TableLookup.lookupNoCache(connection, name));
    assertSame(fresh, TableLookup.requireNoCache(connection, name));
  }

  @Test
  public void onlyOptionalLookupsReturnNullForMissingTables() throws SQLException {
    TableNotFoundException missing = new TableNotFoundException("Sales", "Orders");
    when(connection.getTable(name)).thenThrow(missing);
    when(connection.getTableNoCache(name)).thenThrow(missing);

    assertNull(TableLookup.lookup(connection, name));
    assertNull(TableLookup.lookupNoCache(connection, name));
    assertSame(missing, assertThrows(TableNotFoundException.class,
      () -> TableLookup.requireNoCache(connection, name)));
  }

  @Test
  public void propagatesOtherSqlErrors() throws SQLException {
    SQLException failure = new SQLException("catalog unavailable");
    when(connection.getTable(name)).thenThrow(failure);
    when(connection.getTableNoCache(name)).thenThrow(failure);

    assertSame(failure,
      assertThrows(SQLException.class, () -> TableLookup.lookup(connection, name)));
    assertSame(failure,
      assertThrows(SQLException.class, () -> TableLookup.lookupNoCache(connection, name)));
    assertSame(failure,
      assertThrows(SQLException.class, () -> TableLookup.requireNoCache(connection, name)));
  }

  @Test
  public void systemCatalogNameDependsOnNamespaceMapping() {
    Configuration conf = new Configuration(false);
    assertEquals("SYSTEM.CATALOG", TableLookup.systemCatalog(conf).getNameAsString());
    conf.setBoolean(QueryServices.IS_NAMESPACE_MAPPING_ENABLED, true);
    conf.setBoolean(QueryServices.IS_SYSTEM_TABLE_MAPPED_TO_NAMESPACE, true);
    assertEquals("SYSTEM:CATALOG", TableLookup.systemCatalog(conf).getNameAsString());
  }
}
