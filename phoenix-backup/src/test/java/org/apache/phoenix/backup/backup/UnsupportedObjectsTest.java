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

import static org.apache.phoenix.backup.backup.BackupPreconditionsTest.assertRefusal;
import static org.apache.phoenix.backup.backup.BackupPreconditionsTest.index;
import static org.apache.phoenix.backup.backup.BackupPreconditionsTest.table;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.when;

import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.schema.PIndexState;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.junit.Test;

public class UnsupportedObjectsTest {

  @Test
  public void testSystemTableRefused() {
    assertTableRefused(table("SYSTEM.CATALOG", PTableType.SYSTEM));
  }

  @Test
  public void testViewRefused() {
    assertTableRefused(table("SALES.ORDERS_VIEW", PTableType.VIEW));
  }

  @Test
  public void testIndexAsRootRefused() {
    assertTableRefused(table("SALES.ORDERS_IDX", PTableType.INDEX));
  }

  @Test
  public void testTransactionalRefused() {
    PTable t = table("SALES.ORDERS", PTableType.TABLE);
    when(t.isTransactional()).thenReturn(true);
    assertTableRefused(t);
  }

  @Test
  public void rejectsUnknownKindsAndMissingLocalIds() {
    PTable index = index("SALES.I", PIndexState.ACTIVE);
    when(index.getIndexType()).thenReturn(null);
    assertIndexRefused(index);
    when(index.getIndexType()).thenReturn(PTable.IndexType.LOCAL);
    assertIndexRefused(index);
  }

  @Test
  public void ignoresTheStateOfASupportedObject() throws BackupException {
    PTable table = table("SALES.ORDERS", PTableType.TABLE);
    PTable newTable = table("SALES.ORDERS_1", PTableType.TABLE);
    when(table.getTransformingNewTable()).thenReturn(newTable);
    UnsupportedObjects.checkTable(table);
    UnsupportedObjects.checkIndex(index("SALES.ORDERS_IDX", PIndexState.DISABLE));
  }

  private static void assertTableRefused(PTable table) {
    BackupException e = assertThrows("accepted " + table.getName(), BackupException.class,
      () -> UnsupportedObjects.checkTable(table));
    assertRefusal(e, BackupErrorCode.UNSUPPORTED_OBJECT, table);
  }

  private static void assertIndexRefused(PTable index) {
    BackupException e = assertThrows("accepted " + index.getName(), BackupException.class,
      () -> UnsupportedObjects.checkIndex(index));
    assertRefusal(e, BackupErrorCode.UNSUPPORTED_OBJECT, index);
  }
}
