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

import java.sql.SQLException;
import javax.annotation.Nullable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.TableNotFoundException;
import org.apache.phoenix.util.SchemaUtil;

/** Phoenix metadata lookups for already normalized table names */
public class TableLookup {

  @Nullable
  public static PTable lookup(PhoenixConnection connection, String name) throws SQLException {
    try {
      return connection.getTable(name);
    } catch (TableNotFoundException absent) {
      return null;
    }
  }

  @Nullable
  public static PTable lookupNoCache(PhoenixConnection connection, String name)
    throws SQLException {
    try {
      return requireNoCache(connection, name);
    } catch (TableNotFoundException absent) {
      return null;
    }
  }

  public static PTable requireNoCache(PhoenixConnection connection, String name)
    throws SQLException {
    // Updates the connection, the table it returns can still be the cached one
    connection.getTableNoCache(name);
    String schema = SchemaUtil.getSchemaNameFromFullName(name);
    return connection.getTableFromServerNoCache(Bytes.toBytes(schema),
      Bytes.toBytes(SchemaUtil.getTableNameFromFullName(name)));
  }

  public static TableName systemCatalog(Configuration conf) {
    return SchemaUtil.getPhysicalTableName(PhoenixDatabaseMetaData.SYSTEM_CATALOG_NAME_BYTES, conf);
  }

  public static ObjectRef refOf(PTable table) {
    return ObjectRef.of(null,
      table.getSchemaName() == null ? null : table.getSchemaName().getString(),
      table.getTableName().getString());
  }
}
