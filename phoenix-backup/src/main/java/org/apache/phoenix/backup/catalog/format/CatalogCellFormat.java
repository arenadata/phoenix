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
package org.apache.phoenix.backup.catalog.format;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.util.Bytes;

public class CatalogCellFormat {

  private static final String[] KEY_FIELDS =
    { "tenantId", "schema", "table", "columnName", "columnFamily" };

  private CatalogCellFormat() {
  }

  public static String toText(List<Cell> cells) {
    StringBuilder sb = new StringBuilder();
    for (Cell cell : cells) {
      if (sb.length() > 0) {
        sb.append('\n');
      }
      String[] parts = keyParts(CellUtil.cloneRow(cell));
      for (int i = 0; i < parts.length; i++) {
        if (i > 0) {
          sb.append('|');
        }
        if (parts[i] != null) {
          sb.append(parts[i]);
        }
      }
      sb.append(' ').append(Bytes.toStringBinary(CellUtil.cloneFamily(cell))).append(':')
        .append(Bytes.toStringBinary(CellUtil.cloneQualifier(cell))).append(" ts=")
        .append(cell.getTimestamp()).append(" type=").append(cell.getType()).append(" value=")
        .append(Bytes.toStringBinary(CellUtil.cloneValue(cell)));
    }
    return sb.toString();
  }

  public static ArrayNode toJson(List<Cell> cells) {
    ArrayNode array = JsonNodeFactory.instance.arrayNode();
    for (Cell cell : cells) {
      ObjectNode node = array.addObject();
      String[] parts = keyParts(CellUtil.cloneRow(cell));
      for (int i = 0; i < KEY_FIELDS.length; i++) {
        node.put(KEY_FIELDS[i], parts[i]);
      }
      node.put("qualifier", Bytes.toStringBinary(CellUtil.cloneQualifier(cell)));
      node.put("timestamp", cell.getTimestamp());
      node.put("type", cell.getType().name());
      node.put("value", Bytes.toStringBinary(CellUtil.cloneValue(cell)));
    }
    return array;
  }

  private static String[] keyParts(byte[] row) {
    String[] parts = new String[KEY_FIELDS.length];
    int start = 0;
    for (int i = 0; i < parts.length && start <= row.length; i++) {
      int end = row.length;
      if (i < parts.length - 1) {
        for (int j = start; j < row.length; j++) {
          if (row[j] == 0) {
            end = j;
            break;
          }
        }
      }
      parts[i] = end > start ? Bytes.toStringBinary(row, start, end - start) : null;
      start = end + 1;
    }
    return parts;
  }
}
