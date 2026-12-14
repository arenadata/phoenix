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
package org.apache.phoenix.backup.backup;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Collections;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.schema.LiteralTTLExpression;
import org.apache.phoenix.schema.PIndexState;
import org.apache.phoenix.schema.PNameFactory;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.junit.Test;

public class BackupPreconditionsTest {

  @Test
  public void testSystemTableRefused() {
    assertRootRefused(table("SYSTEM.CATALOG", PTableType.SYSTEM),
      BackupErrorCode.UNSUPPORTED_OBJECT);
  }

  @Test
  public void testViewRefused() {
    assertRootRefused(table("SALES.ORDERS_VIEW", PTableType.VIEW),
      BackupErrorCode.UNSUPPORTED_OBJECT);
  }

  @Test
  public void testIndexAsRootRefused() {
    assertRootRefused(table("SALES.ORDERS_IDX", PTableType.INDEX),
      BackupErrorCode.UNSUPPORTED_OBJECT);
  }

  @Test
  public void testTransactionalRefused() {
    PTable t = table("SALES.ORDERS", PTableType.TABLE);
    when(t.isTransactional()).thenReturn(true);
    assertRootRefused(t, BackupErrorCode.UNSUPPORTED_OBJECT);
  }

  @Test
  public void testTransformInProgressRefused() {
    PTable t = table("SALES.ORDERS", PTableType.TABLE);
    PTable newTable = table("SALES.ORDERS_1", PTableType.TABLE);
    when(t.getTransformingNewTable()).thenReturn(newTable);
    assertRootRefused(t, BackupErrorCode.PRECONDITION_FAILED);
  }

  @Test
  public void testPlainTableAccepted() throws BackupException {
    BackupPreconditions.checkRoot(table("SALES.ORDERS", PTableType.TABLE));
  }

  @Test
  public void testInactiveIndexRefused() {
    PTable index = index("SALES.ORDERS_IDX", PIndexState.DISABLE);
    BackupException e = assertIndexRefused(index, BackupErrorCode.PRECONDITION_FAILED);
    assertEquals("rebuild or drop the index", e.getNextStep());
  }

  @Test
  public void testBuildingIndexRefused() {
    assertIndexRefused(index("SALES.ORDERS_IDX", PIndexState.BUILDING),
      BackupErrorCode.PRECONDITION_FAILED);
  }

  @Test
  public void testActiveIndexAccepted() throws BackupException {
    BackupPreconditions.checkIndex(index("SALES.ORDERS_IDX", PIndexState.ACTIVE));
  }

  @Test
  public void testWarningsWithoutTtlAreEmpty() {
    PTable t = table("SALES.ORDERS", PTableType.TABLE);
    when(t.getTTLExpression()).thenReturn(LiteralTTLExpression.TTL_EXPRESSION_FOREVER);
    assertEquals(Collections.emptyList(), BackupPreconditions.warnings(t));
  }

  @Test
  public void testTtlWarning() {
    PTable t = table("SALES.ORDERS", PTableType.TABLE);
    when(t.getTTLExpression()).thenReturn(LiteralTTLExpression.TTL_EXPRESSION_NOT_DEFINED);
    assertNull(BackupPreconditions.ttlWarning(t));
    when(t.getTTLExpression()).thenReturn(LiteralTTLExpression.TTL_EXPRESSION_FOREVER);
    assertNull(BackupPreconditions.ttlWarning(t));
    when(t.getTTLExpression()).thenReturn(null);
    assertNull(BackupPreconditions.ttlWarning(t));
    when(t.getTTLExpression()).thenReturn(new LiteralTTLExpression(86400));
    assertEquals(
      "SALES.ORDERS has TTL: restored rows older than the TTL are removed at the next major"
        + " compaction",
      BackupPreconditions.ttlWarning(t));
  }

  private static PTable table(String fullName, PTableType type) {
    PTable t = mock(PTable.class);
    when(t.getName()).thenReturn(PNameFactory.newName(fullName));
    when(t.getTableName())
      .thenReturn(PNameFactory.newName(fullName.substring(fullName.indexOf('.') + 1)));
    when(t.getType()).thenReturn(type);
    return t;
  }

  private static PTable index(String fullName, PIndexState state) {
    PTable index = table(fullName, PTableType.INDEX);
    when(index.getIndexState()).thenReturn(state);
    return index;
  }

  private static void assertRootRefused(PTable t, BackupErrorCode code) {
    BackupException e = assertThrows("accepted " + t.getName(), BackupException.class,
      () -> BackupPreconditions.checkRoot(t));
    assertRefusal(e, code, t);
  }

  private static BackupException assertIndexRefused(PTable index, BackupErrorCode code) {
    BackupException e = assertThrows("accepted " + index.getName(), BackupException.class,
      () -> BackupPreconditions.checkIndex(index));
    assertRefusal(e, code, index);
    return e;
  }

  private static void assertRefusal(BackupException e, BackupErrorCode code, PTable pTable) {
    assertEquals(e.getMessage(), code, e.getCode());
    assertEquals(pTable.getName().getString(), e.getObjectName());
    assertNotNull("no next step: " + e.getMessage(), e.getNextStep());
  }
}
