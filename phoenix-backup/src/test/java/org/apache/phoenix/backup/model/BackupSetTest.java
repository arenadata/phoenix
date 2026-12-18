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
package org.apache.phoenix.backup.model;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.util.Arrays;
import java.util.Collections;
import org.junit.Test;

public class BackupSetTest {

  @Test
  public void testSnapshotOrderTablesFirstThenGlobalIndexes() {
    BackupSet set =
      new BackupSet(Arrays.asList(backupObject(1, ObjectKind.TABLE, null, null, "S.A"),
        backupObject(2, ObjectKind.INDEX, "GLOBAL", 1, "S.A_IDX_G"),
        backupObject(3, ObjectKind.INDEX, "LOCAL", 1, "S.A"),
        backupObject(4, ObjectKind.INDEX, "UNCOVERED_GLOBAL", 1, "S.A_IDX_U"),
        backupObject(5, ObjectKind.TABLE, null, null, "S.B"),
        backupObject(6, ObjectKind.INDEX, "GLOBAL", 5, "S.B_IDX_G")), Collections.emptyList());
    assertEquals(Arrays.asList("S.A", "S.B", "S.A_IDX_G", "S.A_IDX_U", "S.B_IDX_G"),
      set.physicalTablesInSnapshotOrder());
  }

  @Test
  public void testSharedPhysicalTableIsListedOnce() {
    BackupSet set =
      new BackupSet(Arrays.asList(backupObject(1, ObjectKind.TABLE, null, null, "S.A"),
        backupObject(2, ObjectKind.INDEX, "GLOBAL", 1, "S.SHARED"),
        backupObject(3, ObjectKind.INDEX, "GLOBAL", 1, "S.SHARED")), Collections.emptyList());
    assertEquals(Arrays.asList("S.A", "S.SHARED"), set.physicalTablesInSnapshotOrder());
  }

  @Test
  public void testListsAreReadOnly() {
    BackupSet set =
      new BackupSet(Collections.singletonList(backupObject(1, ObjectKind.TABLE, null, null, "S.A")),
        Collections.singletonList("w"));
    assertEquals(1, set.getObjects().size());
    assertEquals(Collections.singletonList("w"), set.getWarnings());
    assertThrows(UnsupportedOperationException.class, () -> set.getObjects().clear());
    assertThrows(UnsupportedOperationException.class, () -> set.getWarnings().clear());
  }

  private static BackupObject backupObject(int id, ObjectKind type, String indexType,
    Integer parentId, String physical) {
    BackupObject obj = new BackupObject();
    obj.setId(id);
    obj.setType(type);
    obj.setIndexType(indexType);
    obj.setParentId(parentId);
    obj.setPhysicalTable(physical);
    obj.setName(physical.substring(physical.indexOf('.') + 1));
    return obj;
  }
}
