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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.COLUMN_COUNT;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.DATA_TABLE_NAME;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.DATA_TYPE;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.EXTERNAL_SCHEMA_ID;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.INDEX_DISABLE_TIMESTAMP;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.INDEX_STATE;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.IS_NAMESPACE_MAPPED;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LAST_DDL_TIMESTAMP;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.PHYSICAL_TABLE_NAME;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_SEQ_NUM;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.restore.SavedSystemCatalogRows;
import org.apache.phoenix.util.SchemaUtil;

/**
 * Definition of one table or index: its columns and properties, read from its SYSTEM.CATALOG rows
 */
public class PhoenixTableDefinition {

  private static final List<String> PROPERTIES_MANAGED_BY_PHOENIX =
    Arrays.asList(TABLE_SEQ_NUM, LAST_DDL_TIMESTAMP, COLUMN_COUNT, EXTERNAL_SCHEMA_ID);

  private static final List<String> INDEX_PROPERTIES_MANAGED_BY_PHOENIX =
    Arrays.asList(TABLE_SEQ_NUM, LAST_DDL_TIMESTAMP, INDEX_STATE, INDEX_DISABLE_TIMESTAMP);

  private static final List<String> PROPERTIES_NOT_COPIED =
    Arrays.asList(TABLE_SEQ_NUM, LAST_DDL_TIMESTAMP, COLUMN_COUNT, INDEX_STATE,
      INDEX_DISABLE_TIMESTAMP, DATA_TABLE_NAME, PHYSICAL_TABLE_NAME, IS_NAMESPACE_MAPPED,
      EXTERNAL_SCHEMA_ID);

  private final Map<String, Map<String, String>> columns = new TreeMap<>();
  private final Map<String, String> header = new TreeMap<>();
  private final Map<String, Long> pkTypeTimes = new TreeMap<>();
  private Long origin;

  public PhoenixTableDefinition(ObjectRef object, Collection<Cell> cells) {
    byte[] key = object.catalogKey();
    for (Cell c : cells) {
      byte[] row = CellUtil.cloneRow(c);
      if (!Bytes.startsWith(row, key) || (row.length > key.length && row[key.length] != 0)) {
        continue;
      }
      String qualifier = Bytes.toString(CellUtil.cloneQualifier(c));
      String value = Bytes.toHex(CellUtil.cloneValue(c));
      boolean headerRow = row.length == key.length;
      if (headerRow) {
        if (SavedSystemCatalogRows.isPhoenixRestoreOriginTag(c)) {
          origin = Bytes.toLong(CellUtil.cloneValue(c));
        } else if (!SavedSystemCatalogRows.isPhoenixRestoreIdTag(c)) {
          header.put(qualifier, value);
        }
      } else {
        byte[][] parts = new byte[5][];
        int n = SchemaUtil.getVarChars(row, parts);
        if (n >= 4 && parts[3].length > 0) {
          String family = n == 5 ? Bytes.toString(parts[4]) : null;
          if (family == null && DATA_TYPE.equals(qualifier)) {
            pkTypeTimes.put(Bytes.toString(parts[3]), c.getTimestamp());
          }
          columns.computeIfAbsent(columnKey(family, Bytes.toString(parts[3])), k -> new TreeMap<>())
            .put(qualifier, value);
        }
      }
    }
  }

  public boolean isEmpty() {
    return header.isEmpty() && columns.isEmpty();
  }

  public Long getCreationTime() {
    return origin != null || pkTypeTimes.isEmpty() ? origin : Collections.min(pkTypeTimes.values());
  }

  public boolean isSameTable(PhoenixTableDefinition other) {
    return getCreationTime() != null && getCreationTime().equals(other.getCreationTime());
  }

  private static String columnKey(String family, String name) {
    return family == null
      ? SchemaUtil.getEscapedArgument(name)
      : SchemaUtil.getEscapedArgument(family) + "." + SchemaUtil.getEscapedArgument(name);
  }

  public List<String> compareColumns(PhoenixTableDefinition live, String tableName) {
    List<String> differences = new ArrayList<>();
    TreeSet<String> keys = new TreeSet<>(columns.keySet());
    keys.addAll(live.columns.keySet());
    for (String key : keys) {
      String change;
      if (!columns.containsKey(key)) {
        change = "added since backup";
      } else if (!live.columns.containsKey(key)) {
        change = "dropped since backup";
      } else if (!columns.get(key).equals(live.columns.get(key))) {
        change = "definition changed";
      } else {
        continue;
      }
      differences.add(tableName + " column " + key + ": " + change);
    }
    return differences;
  }

  public List<String> compareTableProperties(PhoenixTableDefinition live, String tableName) {
    List<String> differences = new ArrayList<>();
    for (String field : differentFields(header, live.header, PROPERTIES_MANAGED_BY_PHOENIX)) {
      differences.add(tableName + " table property " + field + " changed");
    }
    return differences;
  }

  public boolean sameIndexDefinition(PhoenixTableDefinition live) {
    return columns.equals(live.columns)
      && differentFields(header, live.header, INDEX_PROPERTIES_MANAGED_BY_PHOENIX).isEmpty();
  }

  public List<String> compareCopy(PhoenixTableDefinition copy, String copyName) {
    List<String> errors = new ArrayList<>();
    for (Map.Entry<String, Map<String, String>> column : columns.entrySet()) {
      Map<String, String> copied = copy.columns.get(column.getKey());
      String name = copyName + " column " + column.getKey();
      if (copied == null) {
        errors.add(name + " is missing");
        continue;
      }
      Set<String> wrong = differentFields(column.getValue(), copied, PROPERTIES_NOT_COPIED);
      if (!wrong.isEmpty()) {
        errors.add(name + " has wrong " + String.join(", ", wrong));
      }
    }
    Set<String> wrong = differentFields(header, copy.header, PROPERTIES_NOT_COPIED);
    if (!wrong.isEmpty()) {
      errors.add(copyName + " has wrong " + String.join(", ", wrong));
    }
    return errors;
  }

  private static Set<String> differentFields(Map<String, String> saved,
    Map<String, String> other, List<String> ignored) {
    Set<String> fields = new TreeSet<>(saved.keySet());
    fields.addAll(other.keySet());
    ignored.forEach(fields::remove);
    fields.removeIf(field -> Objects.equals(saved.get(field), other.get(field)));
    return fields;
  }
}
