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
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.hadoop.hbase.shaded.protobuf.generated.SnapshotProtos.SnapshotDescription;

public class BackupExporterTest {

  private static final Path DATA = new Path("hdfs://backup-nn:8020/backups/b1/data");

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  @Test
  public void testSameFileSystemTypeComparesChecksums() {
    assertEquals(Arrays.asList("-snapshot", "s1", "-copy-to", DATA.toString()),
      BackupExporter.exportArgs("s1", DATA, "hdfs", "hdfs"));
  }

  @Test
  public void testDifferentFileSystemTypeSkipsChecksums() {
    Path s3 = new Path("s3a://bucket/backups/b1/data");
    assertEquals(Arrays.asList("-snapshot", "s1", "-copy-to", s3.toString(), "-no-checksum-verify"),
      BackupExporter.exportArgs("s1", s3, "hdfs", "s3a"));
  }

  @Test
  public void testSchemeComparisonIgnoresCase() {
    assertEquals(4, BackupExporter.exportArgs("s1", DATA, "HDFS", "hdfs").size());
  }

  @Test
  public void testImportCopiesFromTheBackupIntoTheClusterRootUnderTheGivenName() {
    Path root = new Path("hdfs://nn:8020/hbase");
    assertEquals(
      Arrays.asList("-snapshot", "s1", "-target", "s1_op-1", "-copy-from", DATA.toString(),
        "-copy-to", root.toString()),
      BackupExporter.importArgs("s1", DATA, "s1_op-1", root, "hdfs", "hdfs"));
  }

  @Test
  public void testImportFromAnotherFileSystemTypeSkipsChecksums() {
    List<String> args = BackupExporter.importArgs("s1", new Path("s3a://bucket/b"), "s1_op-1",
      new Path("hdfs://nn/hbase"), "s3a", "hdfs");
    assertEquals("-no-checksum-verify", args.get(args.size() - 1));
  }

  @Test
  public void testExpiredExportedSnapshotIsRefused() throws Exception {
    Configuration conf = new Configuration(false);
    Path data = new Path(tmp.newFolder("data").toURI());
    long created = System.currentTimeMillis() - 61_000;
    SnapshotDescription expired = SnapshotDescription.newBuilder().setName("s1")
      .setTable("SALES.ORDERS").setCreationTime(created).setTtl(60).build();
    SnapshotDescriptionUtils.writeSnapshotInfo(expired,
      SnapshotDescriptionUtils.getCompletedSnapshotDir("s1", data), data.getFileSystem(conf));

    BackupException e = assertThrows(BackupException.class,
      () -> new BackupExporter(conf).verify(entry("SALES.ORDERS", "s1", created), data));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains("expired"));
  }

  @Test
  public void testExportedSnapshotOfAnotherTableIsRefused() throws Exception {
    Configuration conf = new Configuration(false);
    Path data = new Path(tmp.newFolder("data").toURI());
    long created = System.currentTimeMillis();
    SnapshotDescription other = SnapshotDescription.newBuilder().setName("s1")
      .setTable("SALES.OTHER").setCreationTime(created).build();
    SnapshotDescriptionUtils.writeSnapshotInfo(other,
      SnapshotDescriptionUtils.getCompletedSnapshotDir("s1", data), data.getFileSystem(conf));
    BackupExporter exporter = new BackupExporter(conf);

    BackupException e = assertThrows(BackupException.class,
      () -> exporter.verify(entry("SALES.ORDERS", "s1", created), data));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains("of SALES.OTHER"));

    e = assertThrows(BackupException.class,
      () -> exporter.verify(entry("SALES.OTHER", "s1", created - 1000), data));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, e.getCode());
  }

  private static PhysicalTableEntry entry(String table, String snapshot, long created) {
    PhysicalTableEntry e = new PhysicalTableEntry();
    e.setName(table);
    e.setSnapshot(snapshot);
    e.setSnapshotTime(Instant.ofEpochMilli(created).toString());
    return e;
  }

  @Test
  public void testClusterRootAccessIsCheckedForTheGivenAction() throws Exception {
    Configuration conf = new Configuration(false);
    Path root = new Path(tmp.newFolder("hbase").toURI());
    CommonFSUtils.setRootDir(conf, root);
    BackupExporter exporter = new BackupExporter(conf);
    FileSystem fs = root.getFileSystem(conf);
    fs.setPermission(root, new FsPermission((short) 0555));
    try {
      exporter.checkClusterAccess(FsAction.READ);

      BackupException e =
        assertThrows(BackupException.class, () -> exporter.checkClusterAccess(FsAction.WRITE));
      assertEquals(BackupErrorCode.PERMISSION_DENIED, e.getCode());
      assertTrue(e.getNextStep(), e.getNextStep().contains("HBase user"));
    } finally {
      fs.setPermission(root, new FsPermission((short) 0755));
    }
  }
}
