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
package org.apache.phoenix.backup.restore.planner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.TreeSet;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.schema.PName;
import org.apache.phoenix.schema.PNameFactory;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.junit.Before;
import org.junit.Test;

public class LiveTableAndIndexesTest {

  private final LiveTableAndIndexes liveObjects = new LiveTableAndIndexes();

  @Before
  public void setUp() {
    liveObjects.add(table("ORDERS", PTableType.TABLE, "SALES.ORDERS"));
    liveObjects.add(table("IDX_L", PTableType.INDEX, "SALES.ORDERS"));
    liveObjects.add(table("IDX_G", PTableType.INDEX, "SALES.IDX_G"));
  }

  @Test
  public void testLocalIndexSharesTheHBaseTable() {
    assertEquals(new TreeSet<>(Arrays.asList("SALES.ORDERS", "SALES.IDX_L")),
      liveObjects.getOwners().get("SALES.ORDERS"));
    assertEquals(Collections.singleton("SALES.IDX_G"), liveObjects.getOwners().get("SALES.IDX_G"));
  }

  @Test
  public void testOnlyIndexesAreListedAsIndexes() {
    assertEquals(new TreeSet<>(Arrays.asList("SALES.IDX_G", "SALES.IDX_L")),
      liveObjects.getIndexes().keySet());
    assertEquals(3, liveObjects.getNames().size());
  }

  @Test
  public void testCollectionsAreReadOnly() {
    assertThrows(UnsupportedOperationException.class,
      () -> liveObjects.getIndexes().remove("SALES.IDX_G"));
    assertThrows(UnsupportedOperationException.class,
      () -> liveObjects.getOwners().remove("SALES.ORDERS"));
    assertThrows(UnsupportedOperationException.class,
      () -> liveObjects.getNames().remove(ObjectRef.of(null, "SALES", "ORDERS")));
  }

  private static PTable table(String name, PTableType type, String hbaseTable) {
    PName fullName = PNameFactory.newName("SALES." + name);
    PName schema = PNameFactory.newName("SALES");
    PName shortName = PNameFactory.newName(name);
    PName physicalName = PNameFactory.newName(hbaseTable);
    PTable table = mock(PTable.class);
    when(table.getName()).thenReturn(fullName);
    when(table.getSchemaName()).thenReturn(schema);
    when(table.getTableName()).thenReturn(shortName);
    when(table.getPhysicalName()).thenReturn(physicalName);
    when(table.getType()).thenReturn(type);
    return table;
  }
}
