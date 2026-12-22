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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.INDEX_TYPE;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.VIEW_INDEX_ID;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.VIEW_INDEX_ID_DATA_TYPE;

import java.util.List;
import java.util.Set;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.types.PDataType;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.schema.types.PLong;
import org.apache.phoenix.schema.types.PSmallint;
import org.apache.phoenix.util.MetaDataUtil;

/**
 * Checks IDs of local indexes. All local indexes of a table keep their rows in the table's own
 * HBase table, and Phoenix tells them apart only by this ID. An index with a wrong ID would return
 * rows of another index.
 */
public class LocalIndexIds {

  /**
   * Checks that the index type and local index ID of the object are the same in the manifest and in
   * its SYSTEM.CATALOG row.
   */
  public static void check(BackupObject object, List<Cell> cells, Set<Long> used)
    throws BackupException {
    if (object.getType() == ObjectKind.INDEX) {
      byte[] type = CatalogRows.headerBytes(cells, object.ref(), INDEX_TYPE);
      PTable.IndexType actual = PTable.IndexType.getDefault();
      if (type != null) {
        if (type.length != 1 || type[0] < 1 || type[0] > PTable.IndexType.values().length) {
          throw BackupException.corruptError(object.ref().getFullName(),
            "invalid index type in SYSTEM.CATALOG");
        }
        actual = PTable.IndexType.fromSerializedValue(type[0]);
      }
      if (!actual.name().equals(object.getIndexType())) {
        throw BackupException.corruptError(object.ref().getFullName(),
          "index type disagrees with SYSTEM.CATALOG");
      }
    } else if (object.getIndexType() != null) {
      throw BackupException.corruptError(object.ref().getFullName(),
        "unexpected index type on base table");
    }
    byte[] id = CatalogRows.headerBytes(cells, object.ref(), VIEW_INDEX_ID);
    if (!object.isLocalIndex()) {
      if (id != null || object.getViewIndexId() != null || object.getViewIndexIdType() != null) {
        throw BackupException.corruptError(object.ref().getFullName(),
          "unexpected local index ID on non-local object");
      }
      return;
    }
    byte[] type = CatalogRows.headerBytes(cells, object.ref(), VIEW_INDEX_ID_DATA_TYPE);
    PDataType<?> dataType;
    if (type == null) {
      dataType = MetaDataUtil.getLegacyViewIndexIdDataType();
    } else if (Bytes.equals(type, PInteger.INSTANCE.toBytes(PLong.INSTANCE.getSqlType()))) {
      dataType = PLong.INSTANCE;
    } else if (Bytes.equals(type, PInteger.INSTANCE.toBytes(PSmallint.INSTANCE.getSqlType()))) {
      dataType = PSmallint.INSTANCE;
    } else {
      throw BackupException.corruptError(object.ref().getFullName(), "unknown local index ID type");
    }
    // MetaDataEndpointImpl allocates one extra zero byte for sequence-generated IDs
    int width = dataType.getByteSize();
    if (
      id == null || (id.length != width && !(id.length == width + 1 && id[width] == 0))
        || !dataType.getSqlTypeName().equals(object.getViewIndexIdType())
    ) {
      throw BackupException.corruptError(object.ref().getFullName(),
        "missing or inconsistent local index ID or type");
    }
    long value = dataType.getCodec().decodeLong(id, 0, SortOrder.getDefault());
    if (!Long.toString(value).equals(object.getViewIndexId())) {
      throw BackupException.corruptError(object.ref().getFullName(), "local index ID is "
        + object.getViewIndexId() + " in manifest, but " + value + " in SYSTEM.CATALOG row");
    }
    if (!used.add(value)) {
      throw BackupException.corruptError(object.ref().getFullName(),
        "another local index of this table already has ID " + value);
    }
  }
}
