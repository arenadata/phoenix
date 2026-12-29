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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.COLUMN_QUALIFIER_COUNTER_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_SEQ_NUM_BYTES;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.schema.types.PLong;

/**
 * Keeps the counters in the catalog rows of one table or index from going back when an old
 * definition is restored. The saved values are lower than the current ones if the table was altered
 * after the backup.
 * <ul>
 * <li>Table version: clients could take two different definitions for the same one
 * <li>Column number of each column family: a new column could read values of another one
 * </ul>
 * {@link LocalIndexSequence} does the same for the IDs of local indexes.
 */
class PhoenixCounterUpdater {
  private static final String NEXT_STEP = "check the saved and current metadata before retrying";

  private final ObjectRef object;
  private final byte[] headerKey;
  private final Map<String, Long> currentCounters;

  /** @param currentCounters counters from before the restore, empty if there was no table */
  PhoenixCounterUpdater(ObjectRef object, Map<String, Long> currentCounters) {
    this.object = object;
    this.headerKey = object.catalogKey();
    this.currentCounters = currentCounters;
  }

  /**
   * Reads the counters of a table or index from its catalog rows.
   * @return version and column counters by the printable form of their row key
   */
  static Map<String, Long> countersOf(ObjectRef object, List<Cell> rows) throws BackupException {
    byte[] headerKey = object.catalogKey();
    byte[] familyPrefix = familyPrefix(headerKey);
    Map<String, Long> counters = new TreeMap<>();
    for (Cell cell : rows) {
      byte[] row = CellUtil.cloneRow(cell);
      boolean isFamily = Bytes.startsWith(row, familyPrefix) && row.length > familyPrefix.length;
      if (
        Bytes.equals(row, headerKey)
          && CellUtil.matchingColumn(cell, TABLE_FAMILY_BYTES, TABLE_SEQ_NUM_BYTES)
      ) {
        counters.merge(Bytes.toStringBinary(row), readVersion(object, cell), Math::max);
      } else if (
        isFamily
          && CellUtil.matchingColumn(cell, TABLE_FAMILY_BYTES, COLUMN_QUALIFIER_COUNTER_BYTES)
      ) {
        counters.merge(Bytes.toStringBinary(row), readColumnCounter(object, cell), Math::max);
      }
    }
    return counters;
  }

  static long versionOf(ObjectRef object, Mutation header) throws BackupException {
    return readVersion(object, header.get(TABLE_FAMILY_BYTES, TABLE_SEQ_NUM_BYTES).get(0));
  }

  private static byte[] familyPrefix(byte[] headerKey) {
    return Bytes.add(headerKey, new byte[] { 0, 0 });
  }

  /**
   * Returns the saved rows with the version above, and the column numbers not below, both the saved
   * and the current ones
   */
  List<Mutation> bumpCounters(List<Mutation> saved) throws BackupException {
    boolean hasVersion = saved.stream()
      .anyMatch(row -> isHeader(row) && row.has(TABLE_FAMILY_BYTES, TABLE_SEQ_NUM_BYTES));
    if (!hasVersion) {
      throw BackupException.conflictError(object.getFullName(), "missing saved header version",
        NEXT_STEP);
    }
    Map<byte[], Long> columnCounters = currentColumnCounters();
    List<Mutation> result = new ArrayList<>();
    for (Mutation row : saved) {
      if (isHeader(row)) {
        result.add(bumpVersion(row));
      } else if (row.has(TABLE_FAMILY_BYTES, COLUMN_QUALIFIER_COUNTER_BYTES)) {
        result.add(bumpColumnCounter(row, columnCounters.remove(row.getRow())));
      } else {
        // Index links and parent checks also have TABLE_SEQ_NUM, but it isn't this object version
        result.add(row);
      }
    }
    // After the header, because the rows that check the parent of an index must stay last
    result.addAll(1, newFamilies(columnCounters));
    return result;
  }

  private boolean isHeader(Mutation row) {
    return Bytes.equals(headerKey, row.getRow());
  }

  /** Counters by row key, one row for each column family */
  private Map<byte[], Long> currentColumnCounters() {
    byte[] familyPrefix = familyPrefix(headerKey);
    Map<byte[], Long> counters = new TreeMap<>(Bytes.BYTES_COMPARATOR);
    currentCounters.forEach((key, counter) -> {
      byte[] row = Bytes.toBytesBinary(key);
      if (Bytes.startsWith(row, familyPrefix)) {
        counters.put(row, counter);
      }
    });
    return counters;
  }

  private Put bumpVersion(Mutation header) throws BackupException {
    long currentVersion = currentCounters.getOrDefault(Bytes.toStringBinary(headerKey), 0L);
    long highest = Math.max(currentVersion, versionOf(object, header));
    if (highest == Long.MAX_VALUE) {
      throw BackupException.conflictError(object.getFullName(), "table version exhausted",
        NEXT_STEP);
    }
    return copyWith(header, TABLE_SEQ_NUM_BYTES, PLong.INSTANCE.toBytes(highest + 1));
  }

  private Put bumpColumnCounter(Mutation family, Long current) throws BackupException {
    Cell cell = family.get(TABLE_FAMILY_BYTES, COLUMN_QUALIFIER_COUNTER_BYTES).get(0);
    long saved = readColumnCounter(object, cell);
    return copyWith(family, COLUMN_QUALIFIER_COUNTER_BYTES,
      toBytes(current == null ? saved : Math.max(saved, current)));
  }

  private static Put copyWith(Mutation row, byte[] qualifier, byte[] value) {
    Put copy = new Put(row.getRow());
    for (Cell cell : row.getFamilyCellMap().get(TABLE_FAMILY_BYTES)) {
      copy.addColumn(TABLE_FAMILY_BYTES, CellUtil.cloneQualifier(cell), cell.getTimestamp(),
        CellUtil.matchingQualifier(cell, qualifier) ? value : CellUtil.cloneValue(cell));
    }
    return copy;
  }

  /**
   * Rows for families that were added after the backup. They keep only the counter, no columns: the
   * family can be added again later, and must not reuse the old numbers.
   */
  private static List<Mutation> newFamilies(Map<byte[], Long> counters) {
    List<Mutation> rows = new ArrayList<>();
    counters.forEach((key, counter) -> {
      Put put = new Put(key).addColumn(TABLE_FAMILY_BYTES, QueryConstants.EMPTY_COLUMN_BYTES,
        QueryConstants.EMPTY_COLUMN_VALUE_BYTES).addColumn(TABLE_FAMILY_BYTES,
          COLUMN_QUALIFIER_COUNTER_BYTES, toBytes(counter));
      rows.add(put);
    });
    return rows;
  }

  private static byte[] toBytes(long columnCounter) {
    return PInteger.INSTANCE.toBytes((int) columnCounter);
  }

  private static long readVersion(ObjectRef object, Cell cell) throws BackupException {
    if (cell.getValueLength() != Long.BYTES) {
      throw BackupException.conflictError(object.getFullName(), "invalid table version", NEXT_STEP);
    }
    return (Long) PLong.INSTANCE.toObject(CellUtil.cloneValue(cell));
  }

  private static long readColumnCounter(ObjectRef object, Cell cell) throws BackupException {
    if (cell.getValueLength() != Integer.BYTES) {
      throw BackupException.conflictError(object.getFullName(), "invalid column qualifier counter",
        NEXT_STEP);
    }
    return (Integer) PInteger.INSTANCE.toObject(CellUtil.cloneValue(cell));
  }
}
