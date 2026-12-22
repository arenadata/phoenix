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
import static org.junit.Assert.assertThrows;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.util.SchemaUtil;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class BackupServiceTest {

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  private final Configuration conf = new Configuration(false);

  @Test
  public void testDDLIsLookedUpByTheExactName() {
    assertEquals("Sales.orders", SchemaUtil.getQualifiedTableName(BackupService.quoted("Sales"),
      BackupService.quoted("orders")));
    assertEquals("orders",
      SchemaUtil.getQualifiedTableName(BackupService.quoted(null), BackupService.quoted("orders")));
  }

  @Test
  public void testFileIsRefusedAsBackupRoot() throws Exception {
    Path file = new Path(tmp.newFile("backups").toURI());
    for (Path root : new Path[] { file, new Path(file, "daily") }) {
      BackupException e = assertThrows(BackupException.class,
        () -> BackupService.checkBackupRootWritable(root, conf));
      assertEquals(BackupErrorCode.PRECONDITION_FAILED, e.getCode());
    }
  }

  @Test
  public void testBackupRootMkdirPermissions() throws Exception {
    Path parent = new Path(tmp.newFolder("backups").toURI());
    BackupService.checkBackupRootWritable(new Path(parent, "phoenix/daily"), conf);

    FileSystem fs = parent.getFileSystem(conf);
    fs.setPermission(parent, new FsPermission((short) 0555));
    try {
      BackupException e = assertThrows(BackupException.class,
        () -> BackupService.checkBackupRootWritable(new Path(parent, "phoenix/daily"), conf));
      assertEquals(BackupErrorCode.PERMISSION_DENIED, e.getCode());
    } finally {
      fs.setPermission(parent, new FsPermission((short) 0755));
    }
  }
}
