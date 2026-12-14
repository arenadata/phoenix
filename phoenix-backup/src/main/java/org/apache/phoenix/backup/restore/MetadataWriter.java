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

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Pair;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.coprocessorclient.MetaDataProtocol.MetaDataMutationResult;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

/**
 * Registers cloned table or index in Phoenix. It sends the object catalog rows, already renamed by
 * {@link CatalogRowRewriter}.
 */
public class MetadataWriter {

  private static final Logger LOG = LoggerFactory.getLogger(MetadataWriter.class);

  private final PhoenixConnection connection;

  public MetadataWriter(PhoenixConnection connection) {
    this.connection = connection;
  }

  public PTable create(List<Mutation> rows, BackupObject cloneObject, PTable parent)
    throws BackupException, SQLException {
    String name = cloneObject.ref().getFullName();
    boolean index = cloneObject.getType() == ObjectKind.INDEX;
    boolean local = index && PTable.IndexType.LOCAL.name().equals(cloneObject.getIndexType());
    ConnectionQueryServices queryServices = connection.getQueryServices();
    boolean namespaceMapped =
      SchemaUtil.isNamespaceMappingEnabled(PTableType.TABLE, queryServices.getConfiguration());

    MetaDataMutationResult result = queryServices.createTable(rows,
      local ? Bytes.toBytes(cloneObject.getPhysicalTable()) : null,
      index ? PTableType.INDEX : PTableType.TABLE, new HashMap<>(),
      families(cloneObject.getPhysicalTable(), local), null, namespaceMapped, false, false, parent);

    switch (result.getMutationCode()) {
      case TABLE_NOT_FOUND:
        return PhoenixRuntime.getTableNoCache(connection, name);
      case TABLE_ALREADY_EXISTS:
      case NEWER_TABLE_FOUND:
        throw new BackupException(BackupErrorCode.CONFLICT, name,
          name + " was created by someone else during the clone",
          "choose another target name then clone again");
      default:
        throw new BackupException(BackupErrorCode.INTERNAL, name,
          "the server refused to create " + name + ": " + result.getMutationCode(),
          "see the server log then clone again");
    }
  }

  /**
   * The families the cloned HBase table already has, for Phoenix's create call.
   * <p>
   * @return list of families for that table. First element of pair is family name (0 or L#0) and
   *         second element of pair is properties map for that family
   */
  @VisibleForTesting
  List<Pair<byte[], Map<String, Object>>> families(String physicalTable, boolean local)
    throws BackupException {
    List<Pair<byte[], Map<String, Object>>> families = new ArrayList<>();
    Admin admin = null;
    try {
      admin = connection.getQueryServices().getAdmin();
      ColumnFamilyDescriptor[] columnFamilies =
        admin.getDescriptor(TableName.valueOf(physicalTable)).getColumnFamilies();
      for (ColumnFamilyDescriptor family : columnFamilies) {
        boolean localFamily =
          family.getNameAsString().startsWith(QueryConstants.LOCAL_INDEX_COLUMN_FAMILY_PREFIX);
        if (localFamily == local) {
          families.add(new Pair<>(family.getName(), new HashMap<>()));
        }
      }
    } catch (IOException | SQLException e) {
      throw new BackupException(BackupErrorCode.INTERNAL, physicalTable,
        "cannot read the column families of HBase table " + physicalTable + ": " + e.getMessage(),
        "check the cluster is reachable then clone again", e);
    } finally {
      // closed apart: a failed close doesn't undo the read
      if (admin != null) {
        try {
          admin.close();
        } catch (IOException e) {
          LOG.warn("Could not close the HBase admin", e);
        }
      }
    }
    return families;
  }
}
