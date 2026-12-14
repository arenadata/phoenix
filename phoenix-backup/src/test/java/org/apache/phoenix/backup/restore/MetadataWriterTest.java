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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Pair;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.junit.Test;

public class MetadataWriterTest {

  @Test
  public void testFamiliesAreReadEvenIfTheAdminFailsToClose() throws Exception {
    TableName table = TableName.valueOf("SALES_NEW.ORDERS");
    Admin admin = mock(Admin.class);
    when(admin.getDescriptor(table)).thenReturn(TableDescriptorBuilder.newBuilder(table)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of("0"))
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of("L#0")).build());
    doThrow(new IOException("close failed")).when(admin).close();
    ConnectionQueryServices services = mock(ConnectionQueryServices.class);
    when(services.getAdmin()).thenReturn(admin);
    PhoenixConnection connection = mock(PhoenixConnection.class);
    when(connection.getQueryServices()).thenReturn(services);

    List<Pair<byte[], Map<String, Object>>> families =
      new MetadataWriter(connection).families("SALES_NEW.ORDERS", false);

    assertEquals(1, families.size());
    assertEquals("0", Bytes.toString(families.get(0).getFirst()));
  }
}
