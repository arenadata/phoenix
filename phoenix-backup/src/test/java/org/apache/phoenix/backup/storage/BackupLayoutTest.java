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
package org.apache.phoenix.backup.storage;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import org.apache.hadoop.fs.Path;
import org.junit.Test;

public class BackupLayoutTest {

  @Test
  public void testPaths() {
    BackupLayout layout =
      new BackupLayout(new Path("hdfs://nn:8020/backups"), "20261210T153012Z-7f3a");
    String dir = "hdfs://nn:8020/backups/20261210T153012Z-7f3a";
    assertEquals(dir, layout.backupDir().toString());
    assertEquals(dir + "/manifest.json", layout.manifest().toString());
    assertEquals(dir + "/metadata", layout.metadataDir().toString());
    assertEquals(dir + "/metadata/system-catalog.cells.pb", layout.catalogCells().toString());
    assertEquals(dir + "/metadata/schema.sql", layout.schemaSql().toString());
    assertEquals(dir + "/data", layout.dataDir().toString());
    assertEquals(dir + "/journal/op-1.json", layout.journal("op-1").toString());
  }

  @Test
  public void testRejectsIdsThatEscapeTheRoot() {
    for (String id : new String[] { "", ".", "..", "a/b", "../x", "a b" }) {
      assertThrows("Accepted backup id '" + id + "'", IllegalArgumentException.class,
        () -> new BackupLayout(new Path("/backups"), id));
    }
  }
}
