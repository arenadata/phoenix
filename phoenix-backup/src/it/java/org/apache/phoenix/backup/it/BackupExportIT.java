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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.net.URI;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.phoenix.backup.backup.BackupExporter;
import org.apache.phoenix.backup.backup.BackupRequest;
import org.apache.phoenix.backup.backup.BackupResult;
import org.apache.phoenix.backup.backup.BackupService;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.end2end.ParallelStatsDisabledIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

@Category(ParallelStatsDisabledTest.class)
public class BackupExportIT extends ParallelStatsDisabledIT {

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  @Test
  public void testExportWritesSnapshotsAndVerifies() throws Exception {
    String full = generateUniqueName() + "." + generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTableWithAllIndexes(conn, full, 20);
      String root = newRoot();
      BackupResult result = service(conn, conf()).backup(request(root, full, StorageMode.EXPORT));

      Manifest m = result.getManifest();
      assertEquals(EnumSet.of(StorageMode.EXPORT), m.getOptions().getStorage());
      // data table + global covered, uncovered and partial index tables
      // local index rows live in the data table
      assertEquals(4, m.getPhysicalTables().size());
      BackupLayout layout = new BackupLayout(new Path(root), result.getBackupId());
      FileSystem fs = layout.dataDir().getFileSystem(conf());
      assertTrue(fs.exists(layout.manifest()));
      BackupExporter exporter = new BackupExporter(conf());
      for (PhysicalTableEntry t : m.getPhysicalTables()) {
        Path snapshotDir =
          SnapshotDescriptionUtils.getCompletedSnapshotDir(t.getSnapshot(), layout.dataDir());
        assertTrue(snapshotDir.toString(), fs.exists(snapshotDir));
        exporter.verify(t, layout.dataDir());
      }
    }
  }

  @Test
  public void testInClusterSnapshotsDeletedByDefault() throws Exception {
    String full = generateUniqueName() + "." + generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTableWithAllIndexes(conn, full, 10);

      BackupResult deleted =
        service(conn, conf()).backup(request(newRoot(), full, StorageMode.EXPORT));
      assertEquals(Collections.emptySet(), snapshotsOf(deleted.getBackupId()));

      BackupResult kept = service(conn, conf())
        .backup(request(newRoot(), full, StorageMode.EXPORT, StorageMode.IN_CLUSTER));
      Set<String> expected = new TreeSet<>();
      for (PhysicalTableEntry t : kept.getManifest().getPhysicalTables()) {
        expected.add(t.getSnapshot());
      }
      assertEquals(4, expected.size());
      assertEquals(expected, snapshotsOf(kept.getBackupId()));
      for (String name : expected) {
        getUtility().getAdmin().deleteSnapshot(name);
      }
    }
  }

  @Test
  public void testCorruptExportDetected() throws Exception {
    String full = generateUniqueName() + "." + generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTableWithAllIndexes(conn, full, 20);
      String root = newRoot();
      BackupResult result = service(conn, conf()).backup(request(root, full, StorageMode.EXPORT));
      BackupLayout layout = new BackupLayout(new Path(root), result.getBackupId());
      PhysicalTableEntry damaged = result.getManifest().getPhysicalTables().get(0);

      FileSystem fs = layout.dataDir().getFileSystem(conf());
      Path archivedTable =
        CommonFSUtils.getTableDir(new Path(layout.dataDir(), HConstants.HFILE_ARCHIVE_DIRECTORY),
          TableName.valueOf(damaged.getName()));
      Path hfile = firstFile(fs, archivedTable);
      assertTrue(fs.delete(hfile, false));

      BackupExporter exporter = new BackupExporter(conf());
      BackupException e = assertThrows("verify passed after deleting " + hfile,
        BackupException.class, () -> exporter.verify(damaged, layout.dataDir()));
      assertEquals(e.getMessage(), BackupErrorCode.BACKUP_CORRUPT, e.getCode());
      assertEquals(damaged.getSnapshot(), e.getObjectName());
      assertNotNull(e.getNextStep());
      // the other snapshots are not affected
      for (PhysicalTableEntry t : result.getManifest().getPhysicalTables()) {
        if (!t.getSnapshot().equals(damaged.getSnapshot())) {
          exporter.verify(t, layout.dataDir());
        }
      }
    }
  }

  @Test
  public void testUnreadableClusterRootLeavesNothing() throws Exception {
    String full = generateUniqueName() + "." + generateUniqueName();
    try (PhoenixConnection conn = connect()) {
      BackupFixtures.createTable(conn, full, 5);
      Configuration wrongRoot = new Configuration(conf());
      CommonFSUtils.setRootDir(wrongRoot, new Path(tmp.newFolder().toURI()));
      String root = newRoot();
      Set<String> before = allSnapshots();
      BackupException e = assertThrows("the backup succeeded", BackupException.class,
        () -> service(conn, wrongRoot).backup(request(root, full, StorageMode.EXPORT)));
      assertEquals(e.getMessage(), BackupErrorCode.PRECONDITION_FAILED, e.getCode());
      assertTrue(e.getMessage(), e.getMessage().contains("hbase.rootdir"));
      assertTrue(e.getNextStep(), e.getNextStep().contains("hbase-site.xml"));
      assertEquals(before, allSnapshots());
      String[] children = new File(URI.create(root)).list();
      assertEquals(Arrays.toString(children), 0, children.length);
    }
  }

  private static BackupRequest request(String root, String table, StorageMode... storage) {
    BackupRequest r = new BackupRequest();
    r.setTables(Collections.singletonList(table));
    r.setRoot(root);
    r.setStorage(EnumSet.copyOf(Arrays.asList(storage)));
    return r;
  }

  private static BackupService service(PhoenixConnection conn, Configuration conf) {
    return new BackupService(conn, conf);
  }

  private static PhoenixConnection connect() throws SQLException {
    return DriverManager.getConnection(getUrl()).unwrap(PhoenixConnection.class);
  }

  private static Configuration conf() {
    return getUtility().getConfiguration();
  }

  private String newRoot() throws Exception {
    return tmp.newFolder().toURI().toString();
  }

  private static Set<String> allSnapshots() throws Exception {
    Set<String> names = new TreeSet<>();
    for (SnapshotDescription d : getUtility().getAdmin().listSnapshots()) {
      names.add(d.getName());
    }
    return names;
  }

  private static Set<String> snapshotsOf(String backupId) throws Exception {
    Set<String> names = new TreeSet<>();
    for (String name : allSnapshots()) {
      if (name.startsWith("phx_bkp_" + backupId + "_")) {
        names.add(name);
      }
    }
    return names;
  }

  private static Path firstFile(FileSystem fs, Path dir) throws Exception {
    RemoteIterator<LocatedFileStatus> it = fs.listFiles(dir, true);
    while (it.hasNext()) {
      FileStatus f = it.next();
      if (!f.getPath().getName().startsWith(".")) {
        return f.getPath();
      }
    }
    throw new AssertionError("no file under " + dir);
  }
}
