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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LAST_DDL_TIMESTAMP_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LINK_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.restore.planner.PhoenixTableDefinition;
import org.apache.phoenix.schema.PTable.LinkType;

/**
 * The SYSTEM.CATALOG rows of one table and its indexes, as they were saved in a backup. In-place
 * restore removes the live rows of the table and writes these rows instead. Rollback does the same
 * with the rows from the safety backup.
 * <p>
 * Table, index and column names, column qualifiers and local index IDs stay as they were, because
 * the restored HBase data uses them. Two things are not copied: the last DDL timestamp, which
 * Phoenix sets again, and the tags of an earlier restore. The time when the table was first created
 * is added as a new tag.
 * <p>
 * This class only checks and prepares the rows. Before they are written,
 * {@link PhoenixCounterUpdater} must bump the version of the table or index above the live one.
 */
public class SavedSystemCatalogRows {

  /**
   * ID of the restore that wrote the header row. After a crash, resume and rollback use it to tell
   * their own rows from a table that someone else created with the same name. It's written together
   * with the row, so a crash can't separate them.
   */
  static final byte[] RESTORE_ID_TAG = Bytes.toBytes("_PHOENIX_RESTORE_ID");

  /**
   * Time when the table or index was first created. Restore writes the catalog rows again, so their
   * own time changes. Without this tag, the next restore would take the table for another one with
   * the same name.
   */
  static final byte[] RESTORE_ORIGIN_TAG = Bytes.toBytes("_PHOENIX_RESTORE_ORIGIN");

  private final Map<ObjectRef, List<Mutation>> indexes = new HashMap<>();

  private final ObjectRef root;
  private final List<Mutation> table;

  private SavedSystemCatalogRows(ObjectRef root, List<Mutation> table) {
    this.root = root;
    this.table = table;
  }

  public static boolean isPhoenixRestoreTag(Cell cell) {
    return isPhoenixRestoreIdTag(cell) || isPhoenixRestoreOriginTag(cell);
  }

  static byte[] restoreIdTag(String token, long version) {
    return Bytes.toBytes(token + ":" + version);
  }

  public static boolean isPhoenixRestoreIdTag(Cell cell) {
    return CellUtil.matchingQualifier(cell, RESTORE_ID_TAG);
  }

  public static boolean isPhoenixRestoreOriginTag(Cell cell) {
    return CellUtil.matchingQualifier(cell, RESTORE_ORIGIN_TAG);
  }

  public static SavedSystemCatalogRows prepare(List<BackupObject> tableAndIndexes,
    List<Cell> savedCells) throws BackupException {
    ObjectRef root = tableAndIndexes.get(0).ref();
    SavedSystemCatalogRows result =
      new SavedSystemCatalogRows(root, copyRows(root, savedCells, true));
    Map<String, Put> links;
    try {
      links = CatalogRowRewriter.extractIndexLinks(result.table);
    } catch (IllegalArgumentException e) {
      throw BackupException.corruptError(root.getFullName(), e.getMessage(), e);
    }
    for (int i = 1; i < tableAndIndexes.size(); i++) {
      ObjectRef index = tableAndIndexes.get(i).ref();
      Put link = links.remove(index.getName());
      byte[] expected =
        Bytes.add(root.catalogKey(), new byte[] { 0, 0 }, Bytes.toBytes(index.getName()));
      if (link == null || !Bytes.equals(link.getRow(), expected)) {
        throw BackupException.corruptError(index.getFullName(), "missing parent link");
      }
      List<Mutation> rows = copyRows(index, savedCells, false);
      rows.add(link);
      result.indexes.put(index, rows);
    }
    if (!links.isEmpty()) {
      throw BackupException.corruptError(root.getFullName(),
        "unexpected index links " + links.keySet());
    }
    return result;
  }

  List<Mutation> tableRows() {
    return table;
  }

  /** Phoenix requires the latest parent sequence as the last mutation of each index create. */
  List<Mutation> indexRows(ObjectRef index, long parentSequence) {
    List<Mutation> saved = indexes.get(index);
    if (saved == null) {
      throw new IllegalArgumentException("index outside restore set: " + index);
    }
    List<Mutation> rows = new ArrayList<>(saved);
    rows.add(CatalogRowRewriter.indexParentRow(root, parentSequence));
    return rows;
  }

  private static List<Mutation> copyRows(ObjectRef object, List<Cell> cells, boolean base)
    throws BackupException {
    Map<byte[], Put> rows = new TreeMap<>(Bytes.BYTES_COMPARATOR);
    for (Cell cell : CatalogRows.cellsOf(cells, object)) {
      if (!CellUtil.matchingFamily(cell, TABLE_FAMILY_BYTES) || !CellUtil.isPut(cell)) {
        throw BackupException.corruptError(object.getFullName(), "unexpected catalog cell");
      }
      // The endpoint assigns the DDL timestamp. Replaying historical timestamps can hide
      // restored cells behind the metadata drop's delete markers.
      if (CellUtil.matchingQualifier(cell, LAST_DDL_TIMESTAMP_BYTES) || isPhoenixRestoreTag(cell)) {
        continue;
      }
      byte[] value = CellUtil.cloneValue(cell);
      if (CellUtil.matchingQualifier(cell, LINK_TYPE_BYTES)) {
        if (
          value.length != 1 || (value[0] != LinkType.PHYSICAL_TABLE.getSerializedValue()
            && !(base && value[0] == LinkType.INDEX_TABLE.getSerializedValue()))
        ) {
          throw BackupException.corruptError(object.getFullName(), "unexpected catalog link type");
        }
      }
      Put put = rows.computeIfAbsent(CellUtil.cloneRow(cell), Put::new);
      byte[] qualifier = CellUtil.cloneQualifier(cell);
      if (put.has(TABLE_FAMILY_BYTES, qualifier)) {
        throw BackupException.corruptError(object.getFullName(), "duplicate catalog cell");
      }
      put.addColumn(TABLE_FAMILY_BYTES, qualifier, HConstants.LATEST_TIMESTAMP, value);
    }
    Long created = new PhoenixTableDefinition(object, cells).getCreationTime();
    Put header = rows.get(object.catalogKey());
    if (created != null && header != null) {
      header.addColumn(TABLE_FAMILY_BYTES, RESTORE_ORIGIN_TAG, HConstants.LATEST_TIMESTAMP,
        Bytes.toBytes(created));
    }
    return new ArrayList<>(rows.values());
  }
}
