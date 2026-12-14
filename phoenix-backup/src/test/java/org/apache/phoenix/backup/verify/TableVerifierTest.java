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
package org.apache.phoenix.backup.verify;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.schema.PIndexState;
import org.apache.phoenix.schema.PNameFactory;
import org.apache.phoenix.schema.PTable;
import org.junit.Test;

public class TableVerifierTest {

  @Test
  public void testIndexTableIsEmptiedEvenIfTheAdminFailsToClose() throws Exception {
    TableName table = TableName.valueOf("SALES_NEW.ORDERS_ORDERS_IDX");
    Admin admin = mock(Admin.class);
    when(admin.isTableEnabled(table)).thenReturn(true);
    doThrow(new IOException("close failed")).when(admin).close();
    ConnectionQueryServices services = mock(ConnectionQueryServices.class);
    when(services.getAdmin()).thenReturn(admin);
    PhoenixConnection connection = mock(PhoenixConnection.class);
    when(connection.getQueryServices()).thenReturn(services);

    new TableVerifier(connection, new Configuration(false))
      .emptyIndexTable("SALES_NEW.ORDERS_ORDERS_IDX", table);

    verify(admin).disableTable(table);
    verify(admin).truncateTable(table, true);
  }

  @Test
  public void testOnlyActiveIndexesAreVerified() {
    assertTrue(TableVerifier.isVerifiable(index(PIndexState.ACTIVE)));
    assertFalse(TableVerifier.isVerifiable(index(PIndexState.DISABLE)));
    assertFalse(TableVerifier.isVerifiable(index(PIndexState.BUILDING)));
  }

  @Test
  public void testIndexThatIsNotActiveIsNotVerified() {
    PTable index = index(PIndexState.DISABLE);
    when(index.getName()).thenReturn(PNameFactory.newName("SALES.ORDERS_IDX_G"));
    BackupException e =
      assertThrows(BackupException.class, () -> new TableVerifier(null, new Configuration(false))
        .verifyIndex(mock(PTable.class), index));
    assertEquals(e.getMessage(), BackupErrorCode.VERIFICATION_FAILED, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains("SALES.ORDERS_IDX_G is DISABLE"));
  }

  @Test
  public void testQuotedNameWithDotIsRefused() {
    BackupException e = assertThrows(BackupException.class,
      () -> new TableVerifier(null, new Configuration(false)).verify("\"SALES.ORDERS\""));
    assertEquals(e.getMessage(), BackupErrorCode.USAGE, e.getCode());
  }

  @Test
  public void testIndexToolHasNoDefaultSchema() {
    Configuration conf = new Configuration(false);
    conf.set(QueryServices.SCHEMA_ATTRIB, "SALES");

    assertEquals("", TableVerifier.indexToolConf(conf).get(QueryServices.SCHEMA_ATTRIB));
    assertEquals("SALES", conf.get(QueryServices.SCHEMA_ATTRIB));
  }

  @Test
  public void testCleanCountsPass() {
    VerifyReport.IndexResult r = counts(200, 0, 0, 0, 0);
    assertEquals(200, r.getValid());
    assertTrue(r.passed());
  }

  @Test
  public void testMissingAndInvalidRowsCount() {
    VerifyReport.IndexResult r = counts(190, 7, 3, 0, 0);
    assertEquals(7, r.getMissing());
    assertEquals(3, r.getInvalid());
    assertFalse(r.passed());
  }

  @Test
  public void testRowsBeyondMaxLookbackCount() {
    VerifyReport.IndexResult r = counts(190, 1, 0, 6, 3);
    assertEquals(7, r.getMissing());
    assertEquals(3, r.getInvalid());
    assertFalse(r.passed());
  }

  @Test
  public void testExtraVerifiedRowsCount() {
    Counters c = new Counters();
    c.findCounter(PhoenixIndexToolJobCounters.BEFORE_REPAIR_EXTRA_VERIFIED_INDEX_ROW_COUNT)
      .setValue(4);
    c.findCounter(PhoenixIndexToolJobCounters.BEFORE_REPAIR_EXTRA_UNVERIFIED_INDEX_ROW_COUNT)
      .setValue(2);
    VerifyReport.IndexResult r = counts(200, 0, 0, 0, 0);
    TableVerifier.setExtraCount(r, c);
    assertEquals(4, r.getExtra());
    assertFalse(r.passed());
  }

  private static PTable index(PIndexState state) {
    PTable index = mock(PTable.class);
    when(index.getIndexState()).thenReturn(state);
    return index;
  }

  private static VerifyReport.IndexResult counts(long valid, long missing, long invalid,
    long beyondMissing, long beyondInvalid) {
    Counters c = new Counters();
    c.findCounter(PhoenixIndexToolJobCounters.BEFORE_REBUILD_VALID_INDEX_ROW_COUNT).setValue(valid);
    c.findCounter(PhoenixIndexToolJobCounters.BEFORE_REBUILD_MISSING_INDEX_ROW_COUNT)
      .setValue(missing);
    c.findCounter(PhoenixIndexToolJobCounters.BEFORE_REBUILD_INVALID_INDEX_ROW_COUNT)
      .setValue(invalid);
    c.findCounter(
      PhoenixIndexToolJobCounters.BEFORE_REBUILD_BEYOND_MAXLOOKBACK_MISSING_INDEX_ROW_COUNT)
      .setValue(beyondMissing);
    c.findCounter(
      PhoenixIndexToolJobCounters.BEFORE_REBUILD_BEYOND_MAXLOOKBACK_INVALID_INDEX_ROW_COUNT)
      .setValue(beyondInvalid);
    VerifyReport.IndexResult r = new VerifyReport.IndexResult();
    TableVerifier.setCounts(r, c);
    return r;
  }
}
