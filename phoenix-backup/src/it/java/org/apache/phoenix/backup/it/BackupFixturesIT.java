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
package org.apache.phoenix.backup.it;

import static org.junit.Assert.assertEquals;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.List;
import org.apache.phoenix.end2end.ParallelStatsDisabledIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.schema.PIndexState;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.SchemaUtil;
import org.junit.Test;
import org.junit.experimental.categories.Category;

@Category(ParallelStatsDisabledTest.class)
public class BackupFixturesIT extends ParallelStatsDisabledIT {

  @Test
  public void testFixturesAreQueryable() throws Exception {
    String t = SchemaUtil.getTableName(generateUniqueName(), generateUniqueName());
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      List<String> idx = BackupFixtures.createTableWithAllIndexes(conn, t, 200);
      assertEquals(4, idx.size());
      assertEquals(200, BackupFixtures.readAll(conn, t).size());
      PTable table = PhoenixRuntime.getTable(conn, t);
      assertEquals(4, table.getIndexes().size());
      for (PTable i : table.getIndexes()) {
        assertEquals(i.getName().getString(), PIndexState.ACTIVE, i.getIndexState());
      }
    }
  }

  @Test
  public void testSaltedFixture() throws Exception {
    String t = SchemaUtil.getTableName(generateUniqueName(), generateUniqueName());
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      BackupFixtures.createSaltedTableWithIndex(conn, t, 50);
      assertEquals(50, BackupFixtures.readAll(conn, t).size());
      PTable table = PhoenixRuntime.getTable(conn, t);
      assertEquals(Integer.valueOf(4), table.getBucketNum());
      assertEquals(1, table.getIndexes().size());
    }
  }
}
