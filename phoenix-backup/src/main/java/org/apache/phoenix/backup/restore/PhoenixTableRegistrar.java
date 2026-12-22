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

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.schema.PTable;

/**
 * Registers the restored table and its indexes in the Phoenix catalog. Their data is already in
 * HBase, but until then Phoenix doesn't know the table, so SQL can't find it.
 * <p>
 * It writes the saved catalog rows with two changes. The version and column counters continue from
 * the ones before the restore.
 */
class PhoenixTableRegistrar {

  private final PhoenixConnection connection;
  private final RestorePlan plan;
  private final String token;
  private final Map<String, Long> previousCounters;

  PhoenixTableRegistrar(PhoenixConnection connection, RestorePlan plan, String token,
    Map<String, Long> previousCounters) {
    this.connection = connection;
    this.plan = plan;
    this.token = token;
    this.previousCounters = previousCounters;
  }

  void register(BackupObject object, SavedSystemCatalogRows rows)
    throws SQLException, BackupException {
    if (object.ref().getFullName().equals(plan.getTable())) {
      register(object, rows.tableRows(), null);
      return;
    }
    PTable table = TableLookup.requireNoCache(connection, plan.getTable());
    register(object, rows.indexRows(object.ref(), table.getSequenceNumber()), table);
  }

  private void register(BackupObject object, List<Mutation> saved, PTable parent)
    throws SQLException, BackupException {
    List<Mutation> mutations =
      new PhoenixCounterUpdater(object.ref(), previousCounters).bumpCounters(saved);
    long version = PhoenixCounterUpdater.versionOf(object.ref(), mutations.get(0));
    ((Put) mutations.get(0)).addColumn(PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES,
      SavedSystemCatalogRows.RESTORE_ID_TAG,
      SavedSystemCatalogRows.restoreIdTag(token, version));
    new MetadataWriter(connection).create(mutations, object, parent);
  }
}
