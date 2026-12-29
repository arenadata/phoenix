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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.IS_NAMESPACE_MAPPED_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.PHYSICAL_TABLE_NAME_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_TYPE_BYTES;

import java.io.IOException;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.coprocessorclient.MetaDataProtocol;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.transform.SystemTransformRecord;
import org.apache.phoenix.schema.transform.TransformClient;
import org.apache.phoenix.schema.types.PBoolean;
import org.apache.phoenix.util.SchemaUtil;
import org.apache.phoenix.util.ViewUtil;

/**
 * Looks for reasons why a live table can't be restored safely: dependent views, an active
 * transform, or another Phoenix table that uses the same HBase table. Adds each one to the plan as
 * a conflict.
 */
public class RestoreConflictChecker {

  private final PhoenixConnection connection;
  private final Admin admin;
  private final TableName catalog;

  public RestoreConflictChecker(PhoenixConnection connection, Admin admin) {
    this.connection = connection;
    this.admin = admin;
    this.catalog = TableLookup.systemCatalog(configuration());
  }

  private Configuration configuration() {
    return connection.getQueryServices().getConfiguration();
  }

  public void checkDependents(ObjectRef ref, RestorePlan plan) throws SQLException, IOException {
    try (Table links = admin.getConnection().getTable(
      ViewUtil.getSystemTableForChildLinks(MetaDataProtocol.PHOENIX_VERSION, configuration()))) {
      if (
        ViewUtil.hasChildViews(links, null,
          ref.getSchema() == null ? null : Bytes.toBytes(ref.getSchema()),
          Bytes.toBytes(ref.getName()), HConstants.LATEST_TIMESTAMP)
      ) {
        plan.addConflict(ref + " has dependent views outside this restore");
      }
    }
  }

  public void checkTransform(PTable table, RestorePlan plan) throws SQLException {
    SystemTransformRecord transform = TransformClient.getTransformRecord(table.getSchemaName(),
      table.getTableName(), table.getParentTableName(), table.getTenantId(), connection);
    if (
      table.getTransformingNewTable() != null || (transform != null
        && !PTable.TaskStatus.COMPLETED.toString().equals(transform.getTransformStatus()))
    ) {
      plan.addConflict(table.getName() + " has an active transform");
    }
  }

  /** Returns the given HBase tables that Phoenix objects outside this restore use */
  public Set<String> checkOtherOwners(Set<String> hbaseTables, Set<ObjectRef> restoredObjects,
    RestorePlan plan) throws IOException {
    Scan scan = new Scan().addColumn(TABLE_FAMILY_BYTES, TABLE_TYPE_BYTES)
      .addColumn(TABLE_FAMILY_BYTES, PHYSICAL_TABLE_NAME_BYTES)
      .addColumn(TABLE_FAMILY_BYTES, IS_NAMESPACE_MAPPED_BYTES);
    scan.setCacheBlocks(false);
    Set<String> usedByOthers = new HashSet<>();
    try (Table t = admin.getConnection().getTable(catalog);
      ResultScanner scanner = t.getScanner(scan)) {
      for (Result row : scanner) {
        byte[] type = row.getValue(TABLE_FAMILY_BYTES, TABLE_TYPE_BYTES);
        if (type == null) {
          continue;
        }
        byte[][] key = new byte[5][];
        if (SchemaUtil.getVarChars(row.getRow(), key) != 3) {
          continue;
        }
        ObjectRef ref =
          ObjectRef.of(Bytes.toString(key[0]), Bytes.toString(key[1]), Bytes.toString(key[2]));
        if (restoredObjects.contains(ref)) {
          continue;
        }
        String name = hbaseTableName(ref, row);
        if (hbaseTables.contains(name)) {
          plan.addConflict("Physical table " + name + " also belongs to " + ref);
          plan.excludeOffline(name);
          usedByOthers.add(name);
        }
      }
    }
    return usedByOthers;
  }

  private static String hbaseTableName(ObjectRef ref, Result row) {
    byte[] physicalTableName = row.getValue(TABLE_FAMILY_BYTES, PHYSICAL_TABLE_NAME_BYTES);
    byte[] namespaceMapped = row.getValue(TABLE_FAMILY_BYTES, IS_NAMESPACE_MAPPED_BYTES);
    String tableName =
      physicalTableName == null ? ref.getName() : Bytes.toString(physicalTableName);
    boolean isNamespaceMapped =
      namespaceMapped != null && Boolean.TRUE.equals(PBoolean.INSTANCE.toObject(namespaceMapped));
    return SchemaUtil.getPhysicalHBaseTableName(ref.getSchema(), tableName, isNamespaceMapped)
      .getString();
  }
}
