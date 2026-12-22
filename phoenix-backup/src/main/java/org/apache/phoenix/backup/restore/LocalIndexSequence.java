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

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import org.apache.hadoop.hbase.HConstants;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PName;
import org.apache.phoenix.schema.SequenceAllocation;
import org.apache.phoenix.schema.SequenceKey;
import org.apache.phoenix.schema.SequenceNotFoundException;
import org.apache.phoenix.util.MetaDataUtil;
import org.apache.phoenix.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The Phoenix sequence that gives IDs to local indexes of a table. All of them share one HBase
 * table, and the ID separates their rows, so an ID must never be given twice.
 */
public class LocalIndexSequence {

  private static final Logger LOG = LoggerFactory.getLogger(LocalIndexSequence.class);

  private final PhoenixConnection connection;

  public LocalIndexSequence(PhoenixConnection connection) {
    this.connection = connection;
  }

  /**
   * Moves the sequence past every local index ID that was used, so a new index can't get an old ID.
   * @param highestId highest ID that an index of the table has or had before the restore, or
   *                  {@link Long#MIN_VALUE} if there are no local indexes
   */
  void advance(ObjectRef table, boolean namespaceMapped, long highestId) throws SQLException {
    if (highestId == Long.MIN_VALUE) {
      return;
    }
    SequenceKey key = key(table, namespaceMapped);
    long target = highestId + 1;
    Long next = nextValue(key);
    if (next == null) {
      create(key, target);
      return;
    }
    if (next >= target) {
      return;
    }
    // The sequence belongs to the table name, so it restarts when a table is dropped and created
    // again. Skip the used IDs in one call. Dropping the sequence could give one ID twice.
    long[] values = new long[1];
    SQLException[] errors = new SQLException[1];
    connection.getQueryServices().incrementSequences(
      Collections.singletonList(new SequenceAllocation(key, target - next)),
      HConstants.LATEST_TIMESTAMP, values, errors);
    if (errors[0] != null) {
      throw errors[0];
    }
  }

  void create(SequenceKey key, long firstId) throws SQLException {
    connection.getQueryServices().createSequence(key.getTenantId(), key.getSchemaName(),
      key.getSequenceName(), firstId, 1, 1, Long.MIN_VALUE, Long.MAX_VALUE, false,
      HConstants.LATEST_TIMESTAMP);
  }

  public boolean exists(ObjectRef table, boolean namespaceMapped) throws SQLException {
    return exists(key(table, namespaceMapped));
  }

  boolean exists(SequenceKey key) throws SQLException {
    return nextValue(key) != null;
  }

  /**
   * Removes the sequence after a rollback removed the table that the restore had created. Never
   * call it while the table exists: the sequence would start again and could give a used ID to a
   * new index.
   */
  void drop(ObjectRef table, boolean namespaceMapped) throws SQLException {
    drop(key(table, namespaceMapped));
  }

  void drop(SequenceKey key) throws SQLException {
    try {
      connection.getQueryServices().dropSequence(key.getTenantId(), key.getSchemaName(),
        key.getSequenceName(), HConstants.LATEST_TIMESTAMP);
    } catch (SequenceNotFoundException e) {
      LOG.debug("Sequence {} is already gone", key);
    }
  }

  SequenceKey key(ObjectRef table, boolean namespaceMapped) {
    PName base =
      SchemaUtil.getPhysicalHBaseTableName(table.getSchema(), table.getName(), namespaceMapped);
    return MetaDataUtil.getViewIndexSequenceKey(null, base,
      connection.getQueryServices().getSequenceSaltBuckets(), namespaceMapped);
  }

  static String nameOf(SequenceKey key) {
    return SchemaUtil.getTableName(key.getSchemaName(), key.getSequenceName());
  }

  private Long nextValue(SequenceKey key) throws SQLException {
    boolean noSchema = key.getSchemaName() == null || key.getSchemaName().isEmpty();
    String sql = "SELECT CURRENT_VALUE FROM SYSTEM.\"SEQUENCE\" "
      + "WHERE TENANT_ID IS NULL AND SEQUENCE_NAME = ? AND SEQUENCE_SCHEMA "
      + (noSchema ? "IS NULL" : "= ?");
    try (PreparedStatement stmt = connection.prepareStatement(sql)) {
      stmt.setString(1, key.getSequenceName());
      if (!noSchema) {
        stmt.setString(2, key.getSchemaName());
      }
      try (ResultSet rs = stmt.executeQuery()) {
        return rs.next() ? rs.getLong(1) : null;
      }
    }
  }
}
