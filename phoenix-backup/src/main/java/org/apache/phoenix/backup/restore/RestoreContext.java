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

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestoreRequest;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.util.SchemaUtil;

class RestoreContext {

  private final PhoenixConnection connection;
  private final Configuration conf;
  private final Admin admin;
  private final RestoreRequest request;
  private final RestorePlan plan;
  private final String operationId;
  private final String token;
  private final ObjectRef table;
  private final boolean namespaceMapped;
  private final Map<String, String> backupSnapshots;
  private final RestoreTableLock tableLock;
  private final SnapshotComparator snapshotComparator;

  RestoreContext(PhoenixConnection connection, Configuration conf, Admin admin,
    RestoreRequest request, RestorePlan plan, String operationId, String token) {
    this.connection = connection;
    this.conf = conf;
    this.admin = admin;
    this.request = request;
    this.plan = plan;
    this.operationId = operationId;
    this.token = token;
    this.table = ObjectRef.of(null, SchemaUtil.getSchemaNameFromFullName(plan.getTable()),
      SchemaUtil.getTableNameFromFullName(plan.getTable()));
    this.namespaceMapped = SchemaUtil.isNamespaceMappingEnabled(PTableType.TABLE,
      connection.getQueryServices().getConfiguration());
    this.backupSnapshots =
      Collections.unmodifiableMap(resolveSnapshotNames(plan, uniqueOperationId()));
    this.tableLock = new RestoreTableLock(admin, token);
    this.snapshotComparator = new SnapshotComparator(admin, conf);
  }

  private String uniqueOperationId() {
    return BackupIds.uniqueOperationId(operationId, token);
  }

  private static Map<String, String> resolveSnapshotNames(RestorePlan plan,
    String uniqueOperationId) {
    Map<String, String> names = new TreeMap<>(plan.getSnapshots());
    for (String table : plan.getImports()) {
      names.put(table, BackupIds.importedSnapshotName(names.get(table), uniqueOperationId));
    }
    return names;
  }

  PhoenixConnection getConnection() {
    return connection;
  }

  Configuration getConf() {
    return conf;
  }

  Admin getAdmin() {
    return admin;
  }

  RestoreRequest getRequest() {
    return request;
  }

  RestorePlan getPlan() {
    return plan;
  }

  String getOperationId() {
    return operationId;
  }

  String getToken() {
    return token;
  }

  String getSafetyBackupId() {
    return BackupIds.safetyBackupId(uniqueOperationId());
  }

  ObjectRef getTable() {
    return table;
  }

  String getHBaseTable() {
    return SchemaUtil
      .getPhysicalHBaseTableName(table.getSchema(), table.getName(), namespaceMapped).getString();
  }

  boolean isNamespaceMapped() {
    return namespaceMapped;
  }

  Map<String, String> getBackupSnapshots() {
    return backupSnapshots;
  }

  RestoreTableLock getTableLock() {
    return tableLock;
  }

  SnapshotComparator getSnapshotComparator() {
    return snapshotComparator;
  }
}
