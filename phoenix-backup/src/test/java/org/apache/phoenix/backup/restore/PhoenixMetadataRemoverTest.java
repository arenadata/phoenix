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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.TableNotFoundException;
import org.junit.Test;

public class PhoenixMetadataRemoverTest {
  private static final ObjectRef TABLE = ObjectRef.of(null, "Sales", "Orders");

  private final PhoenixConnection connection = mock(PhoenixConnection.class);

  @Test
  public void rejectMissingTable() throws Exception {
    mockEmptyCatalog();
    when(connection.getTableNoCache(TABLE.getFullName()))
      .thenThrow(new TableNotFoundException("Sales", "Orders"));
    assertRefused(1, BackupErrorCode.CONFLICT, "table is no longer registered in Phoenix");
  }

  @Test
  public void rejectChangedTable() throws Exception {
    mockEmptyCatalog();
    PTable changed = mock(PTable.class);
    when(changed.getType()).thenReturn(PTableType.TABLE);
    when(changed.getTimeStamp()).thenReturn(2L);
    when(connection.getTableNoCache(TABLE.getFullName())).thenReturn(changed);
    when(connection.getTableFromServerNoCache(any(), any())).thenReturn(changed);
    assertRefused(1, BackupErrorCode.CONFLICT, "table changed since the restore was planned");
  }

  private void mockEmptyCatalog() throws Exception {
    ConnectionQueryServices services = mock(ConnectionQueryServices.class);
    Table catalog = mock(Table.class);
    when(connection.getQueryServices()).thenReturn(services);
    when(services.getConfiguration()).thenReturn(new Configuration(false));
    when(services.getTable(any())).thenReturn(catalog);
    when(catalog.getScanner(any(Scan.class))).thenReturn(mock(ResultScanner.class));
  }

  private void assertRefused(long timestamp, BackupErrorCode code, String reason) {
    BackupException e = assertThrows(BackupException.class,
      () -> new PhoenixMetadataRemover(connection).remove(TABLE, timestamp));
    assertEquals(code, e.getCode());
    assertEquals(reason, e.getReason());
  }
}
