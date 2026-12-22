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

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValueUtil;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.types.PLong;
import org.apache.phoenix.util.ByteUtil;

public class CatalogRows {

  private static final byte[] RANGE_END = new byte[] { 1 };
  private static final byte[] LINK_ROW_SEPARATORS = new byte[] { 0, 0 };
  private static final byte[] LINK_TYPE_QUALIFIER =
    Bytes.toBytes(PhoenixDatabaseMetaData.LINK_TYPE);

  private CatalogRows() {
  }

  public static Scan objectScan(ObjectRef ref) {
    byte[] key = ref.catalogKey();
    return new Scan().withStartRow(key).withStopRow(ByteUtil.concat(key, RANGE_END))
      .readVersions(1);
  }

  public static List<Cell> cellsOf(List<Cell> cells, ObjectRef ref) {
    Scan range = objectScan(ref);
    List<Cell> result = new ArrayList<>();
    for (Cell cell : cells) {
      byte[] row = CellUtil.cloneRow(cell);
      boolean isInRange = Bytes.compareTo(row, range.getStartRow()) >= 0
        && Bytes.compareTo(row, range.getStopRow()) < 0;
      if (isInRange) {
        result.add(cell);
      }
    }
    return result;
  }

  public static long catalogVersion(PhoenixConnection connection) throws SQLException {
    return TableLookup.requireNoCache(connection, PhoenixDatabaseMetaData.SYSTEM_CATALOG_NAME)
      .getTimeStamp();
  }

  public static List<Cell> scanAll(ResultScanner scanner) throws IOException {
    List<Cell> cells = new ArrayList<>();
    Result r = scanner.next();
    while (r != null) {
      for (Cell c : r.rawCells()) {
        cells.add(KeyValueUtil.copyToNewKeyValue(c));
      }
      r = scanner.next();
    }
    return cells;
  }

  public static Long headerLong(List<Cell> cells, ObjectRef ref, String qualifier) {
    byte[] value = headerBytes(cells, ref, qualifier);
    return value == null ? null : (Long) PLong.INSTANCE.toObject(value);
  }

  public static byte[] headerBytes(List<Cell> cells, ObjectRef ref, String qualifier) {
    byte[] key = ref.catalogKey();
    byte[] q = Bytes.toBytes(qualifier);
    for (Cell c : cells) {
      if (
        CellUtil.matchingRows(c, key)
          && CellUtil.matchingFamily(c, QueryConstants.DEFAULT_COLUMN_FAMILY_BYTES)
          && CellUtil.matchingQualifier(c, q)
      ) {
        return CellUtil.cloneValue(c);
      }
    }
    return null;
  }

  public static Set<String> indexLinkNames(List<Cell> cells, ObjectRef ref) {
    byte[] linkRowPrefix = ByteUtil.concat(ref.catalogKey(), LINK_ROW_SEPARATORS);
    Set<String> names = new TreeSet<>();
    for (Cell c : cells) {
      if (isLinkRowOf(c, linkRowPrefix) && hasLinkType(c, PTable.LinkType.INDEX_TABLE)) {
        byte[] row = CellUtil.cloneRow(c);
        names.add(Bytes.toString(row, linkRowPrefix.length, row.length - linkRowPrefix.length));
      }
    }
    return names;
  }

  private static boolean isLinkRowOf(Cell c, byte[] linkRowPrefix) {
    return c.getRowLength() > linkRowPrefix.length
      && Bytes.startsWith(CellUtil.cloneRow(c), linkRowPrefix);
  }

  private static boolean hasLinkType(Cell c, PTable.LinkType linkType) {
    return CellUtil.matchingFamily(c, QueryConstants.DEFAULT_COLUMN_FAMILY_BYTES)
      && CellUtil.matchingQualifier(c, LINK_TYPE_QUALIFIER) && c.getValueLength() == 1
      && c.getValueArray()[c.getValueOffset()] == linkType.getSerializedValue();
  }
}
