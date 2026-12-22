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

import java.io.IOException;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Table;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.jdbc.PhoenixConnection;

public class LiveCatalogReader implements CatalogReader {

  private final Connection connection;
  private final TableName catalogTable;

  public LiveCatalogReader(Connection connection, TableName catalogTable) {
    this.connection = connection;
    this.catalogTable = catalogTable;
  }

  public LiveCatalogReader(PhoenixConnection connection, Admin admin) {
    this(admin.getConnection(),
      TableLookup.systemCatalog(connection.getQueryServices().getConfiguration()));
  }

  @Override
  public List<Cell> rowsOf(ObjectRef ref) throws IOException {
    try (Table table = connection.getTable(catalogTable);
      ResultScanner scanner = table.getScanner(CatalogRows.objectScan(ref))) {
      return CatalogRows.scanAll(scanner);
    }
  }

  @Override
  public void close() {
  }
}
