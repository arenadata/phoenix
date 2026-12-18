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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ManifestIOTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  private FileSystem fs;
  private Path dir;

  @Before
  public void setUp() throws IOException {
    fs = FileSystem.getLocal(new Configuration());
    dir = new Path(tmp.getRoot().toURI());
  }

  @Test
  public void testRoundTrip() throws Exception {
    Manifest original = sampleManifest();
    Path p = new Path(dir, "manifest.json");
    ManifestIO.write(fs, p, original);
    Manifest read = ManifestIO.read(fs, p);

    assertEquals(MAPPER.valueToTree(original), MAPPER.valueToTree(read));
    assertEquals("ORDERS_IDX_G", read.getObjects().get(1).getName());
    assertEquals(ObjectKind.INDEX, read.getObjects().get(1).getType());
    assertEquals(EnumSet.of(StorageMode.EXPORT), read.getOptions().getStorage());
  }

  @Test
  public void testWriteLeavesOnlyTheManifest() throws Exception {
    ManifestIO.write(fs, new Path(dir, "manifest.json"), sampleManifest());
    FileStatus[] files = fs.listStatus(dir);

    assertEquals(Arrays.toString(files), 1, files.length);
    assertEquals("manifest.json", files[0].getPath().getName());
  }

  @Test
  public void testWriteRefusesToOverwrite() throws Exception {
    Path p = new Path(dir, "manifest.json");
    ManifestIO.write(fs, p, sampleManifest());

    assertThrows("overwrite an existing manifest", IOException.class,
      () -> ManifestIO.write(fs, p, sampleManifest()));
  }

  @Test
  public void testUnknownPropertiesAreIgnored() throws Exception {
    ObjectNode json = MAPPER.valueToTree(sampleManifest());
    json.put("addedInFormat1_1", "x");
    ((ObjectNode) json.get("objects").get(0)).put("someNewField", 42);
    Path p = writeRaw("manifest.json", MAPPER.writeValueAsString(json));

    assertEquals("20261210T153012Z-7f3a", ManifestIO.read(fs, p).getBackupId());
  }

  @Test
  public void testIndexParentIsWrittenAsParentId() throws Exception {
    Path p = new Path(dir, "manifest.json");
    ManifestIO.write(fs, p, sampleManifest());
    try (InputStream in = fs.open(p)) {
      JsonNode index = MAPPER.readTree(in).path("objects").get(1);
      assertEquals("ORDERS_IDX_G", index.path("name").asText());
      assertEquals(1, index.path("parentId").asInt());
      assertFalse(index.has("parent"));
    }
  }

  @Test
  public void testOptionsAreWrittenAsOptions() throws Exception {
    Path p = new Path(dir, "manifest.json");
    ManifestIO.write(fs, p, sampleManifest());
    try (InputStream in = fs.open(p)) {
      JsonNode json = MAPPER.readTree(in);
      assertEquals("[\"EXPORT\"]", json.path("options").path("storage").toString());
    }
  }

  @Test
  public void testStorageIsReadAndWrittenAsSetOfModes() throws Exception {
    ObjectNode json = MAPPER.valueToTree(sampleManifest());
    ((ObjectNode) json.get("options")).putArray("storage").add("IN_CLUSTER").add("EXPORT");
    Manifest read = ManifestIO.read(fs, writeRaw("manifest.json", MAPPER.writeValueAsString(json)));
    assertEquals(EnumSet.of(StorageMode.EXPORT, StorageMode.IN_CLUSTER),
      read.getOptions().getStorage());

    Path written = new Path(dir, "written.json");
    ManifestIO.write(fs, written, read);
    try (InputStream in = fs.open(written)) {
      assertEquals("[\"EXPORT\",\"IN_CLUSTER\"]",
        MAPPER.readTree(in).path("options").path("storage").toString());
    }
  }

  @Test
  public void testStatusOfEarlierManifestsIsIgnored() throws Exception {
    ObjectNode json = MAPPER.valueToTree(sampleManifest());
    json.put("status", "COMPLETE");
    Path p = writeRaw("manifest.json", MAPPER.writeValueAsString(json));

    assertEquals("20261210T153012Z-7f3a", ManifestIO.read(fs, p).getBackupId());
  }

  @Test
  public void testNewerFormatVersionIsIncompatible() throws Exception {
    ObjectNode json = MAPPER.valueToTree(sampleManifest());
    json.put("formatVersion", ManifestIO.CURRENT_FORMAT_VERSION + 1);

    assertCode(BackupErrorCode.INCOMPATIBLE_VERSION,
      writeRaw("manifest.json", MAPPER.writeValueAsString(json)));
  }

  @Test
  public void testMissingFormatVersionIsCorrupt() throws Exception {
    ObjectNode json = MAPPER.valueToTree(sampleManifest());
    json.remove("formatVersion");

    assertCode(BackupErrorCode.BACKUP_CORRUPT,
      writeRaw("manifest.json", MAPPER.writeValueAsString(json)));
  }

  @Test
  public void testIncompleteManifestIsCorrupt() throws Exception {
    ObjectNode nullTable = MAPPER.valueToTree(sampleManifest());
    nullTable.withArray("physicalTables").addNull();
    ObjectNode noSnapshot = MAPPER.valueToTree(sampleManifest());
    ((ObjectNode) noSnapshot.withArray("physicalTables").get(0)).remove("snapshot");
    ObjectNode nullObject = MAPPER.valueToTree(sampleManifest());
    nullObject.withArray("objects").addNull();
    ObjectNode noType = MAPPER.valueToTree(sampleManifest());
    ((ObjectNode) noType.withArray("objects").get(0)).remove("type");
    ObjectNode noCatalogVersion = MAPPER.valueToTree(sampleManifest());
    ((ObjectNode) noCatalogVersion.get("source")).remove("catalogVersion");
    ObjectNode noSource = MAPPER.valueToTree(sampleManifest());
    noSource.remove("source");

    int i = 0;
    for (ObjectNode json : Arrays.asList(nullTable, noSnapshot, nullObject, noType,
      noCatalogVersion, noSource)) {
      assertCode(BackupErrorCode.BACKUP_CORRUPT,
        writeRaw("manifest-" + i++ + ".json", MAPPER.writeValueAsString(json)));
    }
  }

  @Test
  public void testMissingFileIsNotFound() {
    assertCode(BackupErrorCode.BACKUP_NOT_FOUND, new Path(dir, "nope/manifest.json"));
  }

  @Test
  public void testMalformedJsonIsCorrupt() throws Exception {
    assertCode(BackupErrorCode.BACKUP_CORRUPT, writeRaw("manifest.json", "{not json"));
    assertCode(BackupErrorCode.BACKUP_CORRUPT, writeRaw("null.json", "null"));
  }

  @Test
  public void testBackupObjectRef() throws Exception {
    BackupObject o = new BackupObject();
    o.setTenantId("acme");
    o.setSchema("SALES");
    o.setName("ORDERS");
    assertEquals("acme:SALES.ORDERS", o.ref().toString());
    assertFalse(MAPPER.valueToTree(o).has("ref"));
  }

  private void assertCode(BackupErrorCode expected, Path p) {
    BackupException e =
      assertThrows("read " + p, BackupException.class, () -> ManifestIO.read(fs, p));
    assertEquals(e.getMessage(), expected, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains(p.getName()));
  }

  private Path writeRaw(String name, String content) throws IOException {
    Path p = new Path(dir, name);
    try (OutputStream out = fs.create(p)) {
      out.write(content.getBytes(StandardCharsets.UTF_8));
    }
    return p;
  }

  static Manifest sampleManifest() {
    Manifest m = new Manifest();
    m.setFormatVersion(ManifestIO.CURRENT_FORMAT_VERSION);
    m.setBackupId("20261210T153012Z-7f3a");
    m.setCreatedAt("2026-12-10T15:30:12Z");
    m.setCreatedBy("phoenix");

    ToolInfo tool = new ToolInfo();
    tool.setName("phoenix-backup");
    tool.setVersion("5.3.0.1-4.3.0-0");
    m.setTool(tool);

    SourceInfo source = new SourceInfo();
    source.setClusterId("c1f0");
    source.setHbaseVersion("2.6.5");
    source.setPhoenixVersion("5.3.0");
    source.setCatalogVersion(1700000000000L);
    source.setNamespaceMapping(true);
    m.setSource(source);

    BackupOptions options = new BackupOptions();
    options.setTables(Arrays.asList("SALES.ORDERS"));
    options.setTenants(null);
    options.setSequences(Collections.emptyList());
    options.setIndexData(true);
    options.setStorage(EnumSet.of(StorageMode.EXPORT));
    m.setOptions(options);

    BackupObject table = new BackupObject();
    table.setId(1);
    table.setSchema("SALES");
    table.setName("ORDERS");
    table.setType(ObjectKind.TABLE);
    table.setPhysicalTable("SALES:ORDERS");
    table.setTableSeqNum(2);
    table.setLastDdlTimestamp(1796992116496L);
    BackupObject index = new BackupObject();
    index.setId(2);
    index.setSchema("SALES");
    index.setName("ORDERS_IDX_G");
    index.setType(ObjectKind.INDEX);
    index.setIndexType("GLOBAL");
    index.setParentId(1);
    index.setPhysicalTable("SALES:ORDERS_IDX_G");
    index.setIndexState("ACTIVE");
    index.setViewIndexId("-32768");
    index.setViewIndexIdType("BIGINT");
    m.setObjects(Arrays.asList(table, index));

    PhysicalTableEntry pt = new PhysicalTableEntry();
    pt.setName("SALES:ORDERS");
    pt.setSnapshot("phx_bkp_20261210T153012Z-7f3a_SALES_ORDERS");
    pt.setSnapshotTime("2026-12-10T15:30:13Z");
    pt.setRegions(4);
    pt.setSizeBytes(123456L);
    m.setPhysicalTables(Collections.singletonList(pt));

    SequenceEntry seq = new SequenceEntry();
    seq.setSchema("SALES");
    seq.setName("ORDERS_ID_");
    seq.setKind("LOCAL_INDEX_ID");
    m.setSequences(Collections.singletonList(seq));

    MetadataFileEntry cells = new MetadataFileEntry();
    cells.setCells(95);
    cells.setSha256("ab12");
    Map<String, MetadataFileEntry> files = new LinkedHashMap<>();
    files.put("metadata/system-catalog.cells.pb", cells);
    m.setMetadataFiles(files);

    ConsistencyInfo consistency = new ConsistencyInfo();
    consistency.setAttempts(1);
    consistency.setDdlDetectedDuringBackup(false);
    m.setConsistency(consistency);
    m.setWarnings(Collections.singletonList("SALES.ORDERS has TTL"));
    return m;
  }
}
