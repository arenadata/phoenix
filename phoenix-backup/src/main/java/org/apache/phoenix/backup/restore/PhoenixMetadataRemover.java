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

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.sql.SQLException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.ipc.CoprocessorRpcUtils.BlockingRpcCallback;
import org.apache.hadoop.hbase.ipc.ServerRpcController;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.coprocessor.generated.MetaDataProtos;
import org.apache.phoenix.coprocessorclient.MetaDataProtocol;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MutationProto.MutationType;
import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

/**
 * Removes a table and its indexes from Phoenix, but keeps their HBase tables.
 * <p>
 * An in-place restore needs this before it writes the definition from the backup: the current one
 * may have other columns or indexes. DROP TABLE cannot be used here, because it also deletes the
 * HBase tables, and the snapshot is restored into them.
 */
public class PhoenixMetadataRemover {

  private final PhoenixConnection connection;

  public PhoenixMetadataRemover(PhoenixConnection connection) {
    this.connection = connection;
  }

  /** Removes the table only if it is the same table as caller has seen */
  public void remove(ObjectRef table, long expectedTimestamp) throws BackupException {
    String name = table.getFullName();
    try {
      long timestamp = Math.max(expectedTimestamp, latestTimestamp(table)) + 1;
      PTable current = TableLookup.lookupNoCache(connection, name);
      if (current == null) {
        throw BackupException.conflictError(name, "table is no longer registered in Phoenix",
          "check who dropped it");
      }
      if (current.getType() != PTableType.TABLE || current.getTimeStamp() != expectedTimestamp) {
        throw BackupException.conflictError(name, "table changed since the restore was planned",
          "check who altered it, then repeat the restore");
      }

      MetaDataProtos.MutationCode code = dropCatalogRows(table.catalogKey(), timestamp);
      switch (code) {
        case TABLE_ALREADY_EXISTS:
          // this is a success path also
          invalidate(current, timestamp);
          for (PTable index : current.getIndexes()) {
            invalidate(index, timestamp);
          }
          return;
        case TABLE_NOT_FOUND:
        case NEWER_TABLE_FOUND:
          throw BackupException.conflictError(name, "table was changed or dropped just now",
            "check who did it, then repeat the restore");
        case UNALLOWED_TABLE_MUTATION:
          // Phoenix refuses to drop a table that has views
          throw BackupException.conflictError(name, "table has dependent views",
            "check who created them, then repeat the restore");
        default:
          throw BackupException.internalError(name, "metadata drop returned " + code,
            "check the catalog before retrying", null);
      }
    } catch (IOException | SQLException e) {
      throw BackupException.internalError(name, "cannot confirm metadata drop: " + e.getMessage(),
        "check the catalog before retrying", e);
    }
  }

  /**
   * Includes delete markers. DROP INDEX deletes the index link a few milliseconds later than the
   * table own timestamp. A drop between the two would find that index again and be refused.
   */
  private long latestTimestamp(ObjectRef object) throws IOException, SQLException {
    ConnectionQueryServices services = connection.getQueryServices();
    byte[] catalog = TableLookup.systemCatalog(services.getConfiguration()).getName();
    Scan scan = CatalogRows.objectScan(object).setRaw(true).readAllVersions();
    try (Table table = services.getTable(catalog); ResultScanner rows = table.getScanner(scan)) {
      return CatalogRows.scanAll(rows).stream().mapToLong(Cell::getTimestamp).max().orElse(0);
    }
  }

  private void invalidate(PTable table, long timestamp) throws SQLException {
    connection.removeTable(null, table.getName().getString(), null, timestamp);
    connection.getQueryServices().clearTableFromCache(HConstants.EMPTY_BYTE_ARRAY,
      table.getSchemaName() == null
        ? HConstants.EMPTY_BYTE_ARRAY
        : table.getSchemaName().getBytes(),
      table.getTableName().getBytes(), timestamp);
  }

  @VisibleForTesting
  MetaDataProtos.MutationCode dropCatalogRows(byte[] key, long timestamp)
    throws IOException, SQLException {
    ConnectionQueryServices services = connection.getQueryServices();
    byte[] catalog = TableLookup.systemCatalog(services.getConfiguration()).getName();
    byte[] delete =
      ProtobufUtil.toMutation(MutationType.DELETE, new Delete(key, timestamp)).toByteArray();
    MetaDataProtos.DropTableRequest request = MetaDataProtos.DropTableRequest.newBuilder()
      .setTableType(PTableType.TABLE.getSerializedValue()).setCascade(false)
      .setClientVersion(MetaDataProtocol.PHOENIX_VERSION)
      .addTableMetadataMutations(ByteString.copyFrom(delete)).build();
    try (Table metadata = services.getTable(catalog)) {
      ServerRpcController controller = new ServerRpcController();
      BlockingRpcCallback<MetaDataProtos.MetaDataResponse> callback = new BlockingRpcCallback<>();
      MetaDataProtos.MetaDataService.newStub(metadata.coprocessorService(key)).dropTable(controller,
        request, callback);
      MetaDataProtos.MetaDataResponse response = callback.get();
      if (controller.getFailedOn() != null) {
        throw controller.getFailedOn();
      }
      if (response == null || !response.hasReturnCode()) {
        throw new IOException("missing metadata drop result");
      }
      return response.getReturnCode();
    }
  }
}
