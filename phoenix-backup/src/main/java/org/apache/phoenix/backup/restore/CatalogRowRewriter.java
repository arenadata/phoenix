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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.DATA_TABLE_NAME_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.IS_NAMESPACE_MAPPED_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LAST_DDL_TIMESTAMP_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.LINK_TYPE_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.PHYSICAL_TABLE_NAME_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_SEQ_NUM_BYTES;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.schema.PTable.LinkType;
import org.apache.phoenix.schema.types.PBoolean;
import org.apache.phoenix.schema.types.PLong;

/**
 * Turns backed-up object's SYSTEM.CATALOG cells into the rows that create its clone: the same rows,
 * with the object's own names and the names it links to replaced by the clone.
 */
public class CatalogRowRewriter {

  private static final int TENANT = 0;
  private static final int SCHEMA = 1;
  private static final int NAME = 2;
  private static final int FAMILY = 4;
  private static final byte[] SEPARATOR = new byte[] { 0 };

  private CatalogRowRewriter() {
  }

  /** Rewrites the cells of mapped objects into one Put operation per row, in row key order */
  public static List<Mutation> rewrite(List<Cell> objectCells, NameMapper nameMapper) {
    Map<byte[], List<Cell>> rows = new TreeMap<>(Bytes.BYTES_COMPARATOR);
    for (Cell cell : objectCells) {
      rows.computeIfAbsent(CellUtil.cloneRow(cell), k -> new ArrayList<>()).add(cell);
    }
    Map<byte[], Mutation> rewritten = new TreeMap<>(Bytes.BYTES_COMPARATOR);
    for (Map.Entry<byte[], List<Cell>> row : rows.entrySet()) {
      Put put = rewriteRow(row.getKey(), row.getValue(), nameMapper);
      if (rewritten.put(put.getRow(), put) != null) {
        throw new IllegalArgumentException(
          "two rows are rewritten to " + Bytes.toStringBinary(put.getRow()));
      }
    }
    return new ArrayList<>(rewritten.values());
  }

  /** Removes the index link rows from table rewritten rows */
  public static Map<String, Put> extractIndexLinks(List<Mutation> tableRows) {
    Map<String, Put> links = new LinkedHashMap<>();
    Iterator<Mutation> it = tableRows.iterator();
    while (it.hasNext()) {
      Mutation row = it.next();
      Byte linkType = readLinkType(row2Cells(row));
      if (linkType == null || linkType != LinkType.INDEX_TABLE.getSerializedValue()) {
        continue;
      }
      byte[][] parts = split(row.getRow());
      if (parts.length <= FAMILY) {
        throw new IllegalArgumentException(
          "index link row without an index name: " + Bytes.toStringBinary(row.getRow()));
      }
      String index = Bytes.toString(parts[FAMILY]);
      if (links.put(index, (Put) row) != null) {
        throw new IllegalArgumentException("two link rows to index " + index);
      }
      it.remove();
    }
    return links;
  }

  /** The row that tells the server which table an index belongs to */
  public static Put indexParentRow(ObjectRef parentTable, long currentSeqNum) {
    Put put = new Put(parentTable.catalogKey());
    put.addColumn(TABLE_FAMILY_BYTES, TABLE_SEQ_NUM_BYTES, HConstants.LATEST_TIMESTAMP,
      PLong.INSTANCE.toBytes(currentSeqNum));
    return put;
  }

  private static Put rewriteRow(byte[] row, List<Cell> cells, NameMapper mapping) {
    byte[][] parts = split(row);
    if (parts.length <= NAME) {
      throw new IllegalArgumentException("not a catalog row key: " + Bytes.toStringBinary(row));
    }
    ObjectRef target = mapping.getCloneObjName(ObjectRef.of(Bytes.toString(parts[TENANT]),
      Bytes.toString(parts[SCHEMA]), Bytes.toString(parts[NAME])));
    parts[TENANT] = bytes(target.getTenantId());
    parts[SCHEMA] = bytes(target.getSchema());
    parts[NAME] = bytes(target.getName());

    Byte linkType = readLinkType(cells);
    if (linkType != null) {
      if (parts.length <= FAMILY) {
        throw new IllegalArgumentException(
          "link row without a linked name: " + Bytes.toStringBinary(row));
      }
      String linked = Bytes.toString(parts[FAMILY]);
      if (linkType == LinkType.INDEX_TABLE.getSerializedValue()) {
        parts[FAMILY] = bytes(mapping.getCloneName(linked));
      } else if (linkType == LinkType.PHYSICAL_TABLE.getSerializedValue()) {
        parts[FAMILY] = bytes(mapping.getClonePhysicalName(linked));
      } else {
        throw new IllegalArgumentException(
          "unexpected link type " + linkType + " in " + Bytes.toStringBinary(row));
      }
    }

    boolean headerRow = parts.length == NAME + 1;
    Put put = new Put(joinBytes(parts));
    for (Cell cell : cells) {
      byte[] qualifier = CellUtil.cloneQualifier(cell);
      // PHYSICAL_TABLE_NAME is set when the data lives in an HBase table with another name
      // The clone HBase tables are named after the clone, and Phoenix finds
      // them by that name only when the column is empty, so it isn't copied
      if (
        Bytes.equals(qualifier, LAST_DDL_TIMESTAMP_BYTES)
          || SavedSystemCatalogRows.isPhoenixRestoreTag(cell)
          || Bytes.equals(qualifier, PHYSICAL_TABLE_NAME_BYTES)
          || (headerRow && Bytes.equals(qualifier, IS_NAMESPACE_MAPPED_BYTES))
      ) {
        continue;
      }
      byte[] value = CellUtil.cloneValue(cell);
      if (Bytes.equals(qualifier, DATA_TABLE_NAME_BYTES)) {
        value = bytes(mapping.getCloneName(Bytes.toString(value)));
      }
      put.addColumn(CellUtil.cloneFamily(cell), qualifier, HConstants.LATEST_TIMESTAMP, value);
    }
    if (headerRow) {
      // Phoenix finds an object's HBase table by this flag
      put.addColumn(TABLE_FAMILY_BYTES, IS_NAMESPACE_MAPPED_BYTES, HConstants.LATEST_TIMESTAMP,
        PBoolean.INSTANCE.toBytes(mapping.isNamespaceMapped()));
    }
    return put;
  }

  private static Byte readLinkType(Collection<Cell> cells) {
    for (Cell cell : cells) {
      if (Bytes.equals(CellUtil.cloneQualifier(cell), LINK_TYPE_BYTES)) {
        byte[] value = CellUtil.cloneValue(cell);
        if (value.length != 1) {
          throw new IllegalArgumentException("LINK_TYPE of " + value.length + " bytes in "
            + Bytes.toStringBinary(CellUtil.cloneRow(cell)));
        }
        return value[0];
      }
    }
    return null;
  }

  private static List<Cell> row2Cells(Mutation row) {
    List<Cell> cells = new ArrayList<>();
    for (List<Cell> family : row.getFamilyCellMap().values()) {
      cells.addAll(family);
    }
    return cells;
  }

  /** Splits catalog row key into tenant, schema, name and column name and family if present */
  private static byte[][] split(byte[] row) {
    List<byte[]> parts = new ArrayList<>();
    int start = 0;
    for (int i = 0; i <= row.length; i++) {
      if (i == row.length || row[i] == 0) {
        parts.add(Arrays.copyOfRange(row, start, i));
        start = i + 1;
      }
    }
    return parts.toArray(new byte[0][]);
  }

  private static byte[] joinBytes(byte[][] parts) {
    byte[] result = parts[0];
    for (int i = 1; i < parts.length; i++) {
      result = Bytes.add(result, SEPARATOR, parts[i]);
    }
    return result;
  }

  private static byte[] bytes(String s) {
    return s == null ? new byte[0] : Bytes.toBytes(s);
  }
}
