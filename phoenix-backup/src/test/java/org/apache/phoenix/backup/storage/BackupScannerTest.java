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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.AccessControlException;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.BackupOptions;
import org.apache.phoenix.backup.model.BackupStatus;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.SourceInfo;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.util.SchemaUtil;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class BackupScannerTest {

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  private final Set<String> clusterSnapshots = new HashSet<>();
  private FileSystem fs;
  private Path root;

  @Before
  public void setUp() throws Exception {
    fs = FileSystem.getLocal(new Configuration(false));
    root = new Path(tmp.getRoot().toURI());
  }

  @Test
  public void testListsCompleteAndIncompleteBackupsInIdOrder() throws Exception {
    writeBackup("20261211T100000Z-0002", StorageMode.EXPORT, "S.B", "S.C");
    fs.mkdirs(new Path(root, "20261211T090000Z-0001"));
    fs.create(new Path(root, "notes.txt")).close();

    List<BackupSummary> list = BackupScanner.list(fs, root, null, clusterSnapshots);

    assertEquals(Arrays.asList("20261211T090000Z-0001", "20261211T100000Z-0002"), ids(list));

    BackupSummary incomplete = list.get(0);
    assertEquals(BackupStatus.INCOMPLETE, incomplete.getStatus());
    assertNull(incomplete.getCreatedAt());
    assertTrue(incomplete.getTables().isEmpty());
    assertNull(incomplete.getErrorCode());

    BackupSummary complete = list.get(1);
    assertEquals(BackupStatus.COMPLETE, complete.getStatus());
    assertEquals("2026-12-11T10:00:00Z", complete.getCreatedAt());
    assertEquals(Arrays.asList("S.B", "S.C"), complete.getTables());
    assertEquals(EnumSet.of(StorageMode.EXPORT), complete.getStorage());
  }

  @Test
  public void testCorruptManifestIsCorrupt() throws Exception {
    writeManifest("20261211T100000Z-0003", "{");

    List<BackupSummary> list = BackupScanner.list(fs, root, null, clusterSnapshots);

    assertEquals(1, list.size());
    assertEquals(BackupStatus.CORRUPT, list.get(0).getStatus());
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, list.get(0).getErrorCode());
  }

  @Test
  public void testIncompleteManifestIsCorruptAndOthersAreListed() throws Exception {
    writeBackup("20261211T100000Z-0001", StorageMode.IN_CLUSTER, "S.A");
    writeManifest("20261211T100000Z-0002", "{\"formatVersion\": 1, \"physicalTables\": [null]}");

    List<BackupSummary> list = BackupScanner.list(fs, root, null, clusterSnapshots);

    assertEquals(BackupStatus.COMPLETE, list.get(0).getStatus());
    assertEquals(BackupStatus.CORRUPT, list.get(1).getStatus());
  }

  @Test
  public void testNewerFormatIsIncompatibleVersion() throws Exception {
    writeManifest("20261211T100000Z-0004",
      "{\"formatVersion\": " + (ManifestIO.CURRENT_FORMAT_VERSION + 1) + "}");

    List<BackupSummary> list = BackupScanner.list(fs, root, null, clusterSnapshots);

    assertEquals(BackupStatus.INCOMPATIBLE_VERSION, list.get(0).getStatus());
    assertEquals(BackupErrorCode.INCOMPATIBLE_VERSION, list.get(0).getErrorCode());
  }

  @Test
  public void testManifestWithoutReadPermissionIsUnreadable() throws Exception {
    writeBackup("20261211T100000Z-0005", StorageMode.EXPORT, "S.A");
    FileSystem denying = new FilterFileSystem(fs) {
      @Override
      public FSDataInputStream open(Path f) throws IOException {
        throw new AccessControlException("Permission denied: user=alice, access=READ");
      }
    };

    List<BackupSummary> list = BackupScanner.list(denying, root, null, clusterSnapshots);

    assertEquals(BackupStatus.UNREADABLE, list.get(0).getStatus());
    assertEquals(BackupErrorCode.PERMISSION_DENIED, list.get(0).getErrorCode());
  }

  @Test
  public void testTableFilterIsNormalizedAndSkipsIncomplete() throws Exception {
    writeBackup("20261211T100000Z-0001", StorageMode.IN_CLUSTER, "S.A");
    writeBackup("20261211T100000Z-0002", StorageMode.EXPORT, "S.B");
    fs.mkdirs(new Path(root, "20261211T100000Z-0003"));

    List<BackupSummary> list = BackupScanner.list(fs, root, "s.a", clusterSnapshots);

    assertEquals(Collections.singletonList("20261211T100000Z-0001"), ids(list));
    assertEquals(EnumSet.of(StorageMode.IN_CLUSTER), list.get(0).getStorage());
  }

  @Test
  public void testInClusterBackupWithADeletedSnapshotIsSnapshotsMissing() throws Exception {
    writeBackup("20261211T100000Z-0001", StorageMode.IN_CLUSTER, "S.A");
    writeBackup("20261211T100000Z-0002", StorageMode.IN_CLUSTER, "S.B", "S.C");
    clusterSnapshots.remove("phx_bkp_20261211T100000Z-0002_S.C");

    List<BackupSummary> list = BackupScanner.list(fs, root, null, clusterSnapshots);

    assertEquals(BackupStatus.COMPLETE, list.get(0).getStatus());
    assertEquals(BackupStatus.SNAPSHOTS_MISSING, list.get(1).getStatus());
    assertEquals(Arrays.asList("S.B", "S.C"), list.get(1).getTables());
  }

  @Test
  public void testStatusChecksSnapshotsOnlyWhenStoredOnlyInCluster() throws Exception {
    writeBackup("20261211T100000Z-0001", StorageMode.IN_CLUSTER, "S.A", "S.B");
    writeBackup("20261211T100000Z-0002", StorageMode.EXPORT, "S.C");
    Manifest inCluster =
      ManifestIO.read(fs, new BackupLayout(root, "20261211T100000Z-0001").manifest());
    Manifest exported =
      ManifestIO.read(fs, new BackupLayout(root, "20261211T100000Z-0002").manifest());

    assertTrue(BackupScanner.inClusterOnly(inCluster));
    assertFalse(BackupScanner.inClusterOnly(exported));
    assertEquals(BackupStatus.COMPLETE, BackupScanner.status(inCluster, clusterSnapshots));
    clusterSnapshots.remove("phx_bkp_20261211T100000Z-0001_S.B");
    assertEquals(BackupStatus.SNAPSHOTS_MISSING, BackupScanner.status(inCluster, clusterSnapshots));
    clusterSnapshots.clear();
    assertEquals(BackupStatus.COMPLETE, BackupScanner.status(exported, clusterSnapshots));
  }

  @Test(expected = FileNotFoundException.class)
  public void testMissingRootThrows() throws Exception {
    BackupScanner.list(fs, new Path(root, "missing"), null, clusterSnapshots);
  }

  @Test
  public void testEmptyRootListsNothing() throws Exception {
    assertTrue(BackupScanner.list(fs, root, null, clusterSnapshots).isEmpty());
  }

  private void writeBackup(String id, StorageMode storage, String... tables) throws Exception {
    Manifest manifest = new Manifest();
    manifest.setFormatVersion(ManifestIO.CURRENT_FORMAT_VERSION);
    manifest.setBackupId(id);
    manifest.setCreatedAt(id.substring(0, 4) + "-" + id.substring(4, 6) + "-" + id.substring(6, 8)
      + "T" + id.substring(9, 11) + ":" + id.substring(11, 13) + ":" + id.substring(13, 15) + "Z");

    BackupOptions options = new BackupOptions();
    options.setTables(Arrays.asList(tables));
    options.setStorage(EnumSet.of(storage));
    manifest.setOptions(options);
    SourceInfo source = new SourceInfo();
    source.setCatalogVersion(1);
    manifest.setSource(source);

    List<BackupObject> objects = new ArrayList<>();
    List<PhysicalTableEntry> snapshots = new ArrayList<>();
    for (String table : tables) {
      BackupObject obj = new BackupObject();
      obj.setSchema(SchemaUtil.getSchemaNameFromFullName(table));
      obj.setName(SchemaUtil.getTableNameFromFullName(table));
      obj.setType(ObjectKind.TABLE);
      objects.add(obj);
      PhysicalTableEntry entry = new PhysicalTableEntry();
      entry.setName(table);
      entry.setSnapshot("phx_bkp_" + id + "_" + table);
      snapshots.add(entry);
      clusterSnapshots.add(entry.getSnapshot());
    }
    manifest.setObjects(objects);
    manifest.setPhysicalTables(snapshots);

    BackupLayout layout = new BackupLayout(root, id);
    fs.mkdirs(layout.backupDir());
    ManifestIO.write(fs, layout.manifest(), manifest);
  }

  private void writeManifest(String id, String json) throws Exception {
    fs.mkdirs(new Path(root, id));
    try (OutputStream out = fs.create(new BackupLayout(root, id).manifest())) {
      out.write(json.getBytes(StandardCharsets.UTF_8));
    }
  }

  private static List<String> ids(List<BackupSummary> list) {
    List<String> ids = new ArrayList<>();
    for (BackupSummary s : list) {
      ids.add(s.getBackupId());
    }
    return ids;
  }
}
