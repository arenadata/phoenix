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
package org.apache.phoenix.backup.backup;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.BackupSet;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PName;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.TableNotFoundException;
import org.apache.phoenix.schema.transform.SystemTransformRecord;
import org.apache.phoenix.schema.transform.TransformClient;

public class BackupSetResolver {

  private final PhoenixConnection connection;

  public BackupSetResolver(PhoenixConnection connection) {
    this.connection = connection;
  }

  public BackupSet resolve(List<String> tableNames) throws BackupException, SQLException {
    if (tableNames.isEmpty()) {
      throw new BackupException(BackupErrorCode.USAGE, null, "no tables passed",
        "pass at least one table");
    }
    Set<String> names = new LinkedHashSet<>();
    for (String name : tableNames) {
      names.add(ObjectRef.normalizeFullName(name));
    }
    List<BackupObject> objects = new ArrayList<>();
    List<String> warnings = new ArrayList<>();
    for (String name : names) {
      PTable table = load(name);
      UnsupportedObjects.checkTable(table);
      BackupPreconditions.checkTable(table);
      checkNoActiveTransform(table);
      // local indexes share one HBase table
      Set<Long> localIndexIds = new HashSet<>();
      List<PTable> indexes = new ArrayList<>(table.getIndexes());
      indexes.sort(Comparator.comparing(i -> i.getName().getString()));
      for (PTable index : indexes) {
        UnsupportedObjects.checkIndex(index);
        BackupPreconditions.checkIndex(index);
        checkNoActiveTransform(index);
        if (index.getParentName() == null || !name.equals(index.getParentName().getString())) {
          throw BackupException.preconditionError(name,
            "index " + index.getName() + " has an inconsistent parent", "check the catalog");
        }
        if (index.getViewIndexId() != null && !localIndexIds.add(index.getViewIndexId())) {
          throw BackupException.preconditionError(name,
            "duplicate local index ID " + index.getViewIndexId(), "check the catalog");
        }
      }
      BackupObject root = toObject(table, objects.size() + 1, ObjectKind.TABLE, null);
      objects.add(root);
      for (PTable index : indexes) {
        objects.add(toObject(index, objects.size() + 1, ObjectKind.INDEX, root.getId()));
      }
      warnings.addAll(BackupPreconditions.warnings(table));
    }
    return new BackupSet(objects, warnings);
  }

  private PTable load(String name) throws BackupException, SQLException {
    try {
      return TableLookup.requireNoCache(connection, name);
    } catch (TableNotFoundException e) {
      throw new BackupException(BackupErrorCode.PRECONDITION_FAILED, name, "table not found",
        "check the name, quote case-sensitive names, e.g. \"Schema\".\"Table\"", e);
    }
  }

  private void checkNoActiveTransform(PTable table) throws BackupException, SQLException {
    SystemTransformRecord record = TransformClient.getTransformRecord(table.getSchemaName(),
      table.getTableName(), table.getParentTableName(), table.getTenantId(), connection);
    if (
      record != null && !PTable.TaskStatus.COMPLETED.toString().equals(record.getTransformStatus())
    ) {
      throw BackupPreconditions.transformInProgressError(table.getName().getString());
    }
  }

  private static BackupObject toObject(PTable table, int id, ObjectKind kind, Integer parentId) {
    BackupObject obj = new BackupObject();
    obj.setId(id);
    obj.setTenantId(emptyToNull(table.getTenantId()));
    obj.setSchema(emptyToNull(table.getSchemaName()));
    obj.setName(table.getTableName().getString());
    obj.setType(kind);
    obj.setParentId(parentId);
    obj.setPhysicalTable(table.getPhysicalName().getString());
    obj.setTableSeqNum(table.getSequenceNumber());
    obj.setLastDdlTimestamp(table.getLastDDLTimestamp());
    obj.setMultiTenant(table.isMultiTenant());
    if (kind == ObjectKind.INDEX) {
      obj.setIndexType(table.getIndexType().name());
      obj.setIndexState(table.getIndexState().name());
      if (table.getViewIndexId() != null) {
        obj.setViewIndexId(String.valueOf(table.getViewIndexId()));
        obj.setViewIndexIdType(table.getviewIndexIdType().getSqlTypeName());
      }
    }
    return obj;
  }

  private static String emptyToNull(PName name) {
    return name == null || name.getString().isEmpty() ? null : name.getString();
  }
}
