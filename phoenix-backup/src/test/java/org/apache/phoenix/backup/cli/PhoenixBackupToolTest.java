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
package org.apache.phoenix.backup.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.catalog.CellsFile;
import org.apache.phoenix.backup.journal.JournalStoreTest;
import org.apache.phoenix.backup.model.*;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;

import static org.junit.Assert.*;

public class PhoenixBackupToolTest {

  private static final String OPERATION_LINE = "Operation op-\\d{8}T\\d{6}Z-[0-9a-f]{4}";
  private static final String BACKUP_ID = "20261211T000000Z-beef";

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  private String out;
  private String err;

  @Test
  public void testNoCommandPrintsUsage() throws Exception {
    assertEquals(1, run());
    assertTrue(err, err.contains("usage: phoenix-backup"));
    for (String command : new String[] { "backup", "clone", "restore", "verify", "list",
      "describe" }) {
      assertTrue(command, err.contains(command));
    }
  }

  @Test
  public void testUnknownCommandPrintsUsage() throws Exception {
    assertEquals(1, run("unknown"));
    assertTrue(err, err.contains("Unknown command: unknown"));
    assertTrue(err, err.contains("usage: phoenix-backup"));
    assertEquals("", out);
  }

  @Test
  public void testHelpListsCommands() throws Exception {
    assertEquals(0, run("--help"));
    assertTrue(out, out.contains("usage: phoenix-backup"));
    assertTrue(out, out.contains("describe"));
  }

  @Test
  public void testBackupWithoutTablesIsUsageError() throws Exception {
    assertEquals(1, run("backup", "--root", "file:///tmp/backups"));
    assertTrue(err, err.contains("tables"));
    assertTrue(err, err.contains("usage: phoenix-backup backup"));
  }

  @Test
  public void testUnknownOptionIsUsageError() throws Exception {
    assertEquals(1, run("list", "--bogus"));
    assertTrue(err, err.contains("bogus"));
  }

  @Test
  public void testBackupHelpListsOptions() throws Exception {
    assertEquals(0, run("backup", "--help"));
    assertOptions(out, "--tables", "--root", "--storage", "--dry-run", "--json", "--help");
    assertFalse(out, out.contains("--in-cluster"));
    assertFalse(out, out.contains("--keep-snapshots"));
    assertFalse(err, err.contains("Operation"));
  }

  @Test
  public void testRestoreRequiresExplicitPreview() throws Exception {
    assertEquals(1, run("restore", "--backup", "b1", "--table", "T"));
    assertTrue(err, err.contains("pass --dry-run"));
    for (String policy : new String[] { "ignore", "keep-rebuild" }) {
      assertEquals(1,
        run("restore", "--dry-run", "--backup", "b1", "--table", "T", "--on-new-index", policy));
      assertTrue(err, err.contains("use drop"));
    }
  }

  @Test
  public void testRestoreRefusesStorageThatCannotKeepTheJournal() throws Exception {
    Configuration conf = new Configuration(false);
    conf.setClass("fs.s3a.impl", JournalStoreTest.FakeS3.class, FileSystem.class);
    for (String mode : new String[] { "--dry-run", "--execute" }) {
      assertEquals(2,
        run(conf, "restore", mode, "--backup", "b1", "--table", "T", "--root", "s3a:///backups"));
      assertTrue(err, err.contains("restore can't keep its journal on s3a"));
    }
  }

  @Test
  public void testEveryCommandHasHelp() throws Exception {
    assertEquals(0, run("restore", "--help"));
    assertOptions(out, "--backup", "--table", "--dry-run", "--on-new-index", "--json");
    assertEquals(0, run("clone", "--help"));
    assertOptions(out, "--backup", "--table", "--as", "--root", "--map", "--dry-run", "--json");
    assertEquals(0, run("verify", "--help"));
    assertOptions(out, "--table", "--json");
    assertEquals(0, run("list", "--help"));
    assertOptions(out, "--root", "--table", "--json");
    assertEquals(0, run("describe", "--help"));
    assertOptions(out, "--backup", "--root", "--catalog", "--json");
  }

  @Test
  public void testBackupWithoutRootIsUsageError() throws Exception {
    assertEquals(1, run("backup", "--tables", "SALES.ORDERS"));
    String[] lines = err.split("\n");
    assertTrue(err, lines[0].matches(OPERATION_LINE));
    assertTrue(err, err.contains("USAGE"));
    assertTrue(err, err.contains("phoenix.backup.root"));
  }

  @Test
  public void testUsageErrorAsJson() throws Exception {
    assertEquals(1, run("backup", "--tables", "SALES.ORDERS", "--json"));
    JsonNode json = new ObjectMapper().readTree(out);
    assertEquals("backup", json.get("command").asText());
    assertEquals("FAILED", json.get("status").asText());
    assertEquals("USAGE", json.get("error").get("code").asText());
    assertEquals(1, json.get("error").get("exitCode").asInt());
    assertEquals(err.split("\n")[0], "Operation " + json.get("operationId").asText());
  }

  @Test
  public void testQuotedNamesKeepTheirQuotes() throws Exception {
    Options options = new CloneCommand().allOptions();
    CommandLine cmd = PhoenixBackupTool.parse(options, new String[] { "--backup", "b", "--root",
      "r", "--table", "\"Sales\".\"orders\"", "--as", "\"Orders\"" });
    assertEquals("\"Sales\".\"orders\"", cmd.getOptionValue("table"));
    assertEquals("\"Orders\"", cmd.getOptionValue("as"));

    cmd = PhoenixBackupTool.parse(options, new String[] { "--backup", "b", "--root", "r",
      "--table=\"Sales\".\"orders\"", "--as=\"Orders\"" });
    assertEquals("\"Sales\".\"orders\"", cmd.getOptionValue("table"));
    assertEquals("\"Orders\"", cmd.getOptionValue("as"));
  }

  @Test
  public void testStorageModesAreParsed() throws Exception {
    assertEquals(EnumSet.of(StorageMode.EXPORT), BackupCommand.parseStorage("export"));
    assertEquals(EnumSet.of(StorageMode.IN_CLUSTER), BackupCommand.parseStorage("IN_CLUSTER"));
    assertEquals(EnumSet.of(StorageMode.EXPORT, StorageMode.IN_CLUSTER),
      BackupCommand.parseStorage("in-cluster, export"));
  }

  @Test
  public void testBackupJsonListsSnapshotNames() {
    PhysicalTableEntry entry = new PhysicalTableEntry();
    entry.setName("SALES.ORDERS");
    entry.setSnapshot("phx_bkp_" + BACKUP_ID + "_SALES.ORDERS");
    Manifest m = new Manifest();
    m.setPhysicalTables(Collections.singletonList(entry));
    assertEquals(Collections.singletonList("phx_bkp_" + BACKUP_ID + "_SALES.ORDERS"),
      BackupCommand.snapshotNames(m));
  }

  @Test
  public void testUnknownStorageModeIsUsageError() throws Exception {
    assertEquals(1,
      run("backup", "--tables", "SALES.ORDERS", "--root", root(), "--storage", "export,tape"));
    assertTrue(err, err.contains("USAGE"));
    assertTrue(err, err.contains("'tape'"));
  }

  @Test
  public void testEmptyStorageIsUsageError() throws Exception {
    assertEquals(1, run("backup", "--tables", "SALES.ORDERS", "--root", root(), "--storage", ","));
    assertTrue(err, err.contains("USAGE"));
    assertTrue(err, err.contains("no storage mode"));
  }

  @Test
  public void testCloneMapWithoutEqualsIsUsageError() throws Exception {
    assertEquals(1, run("clone", "--backup", "20261211T000000Z-beef", "--table", "SALES.ORDERS",
      "--as", "SALES_NEW.ORDERS", "--root", root(), "--map", "SALES.ORDERS_IDX"));
    assertTrue(err, err.contains("--map"));
  }

  @Test
  public void testDescribeUnknownBackupIsNotFound() throws Exception {
    assertEquals(6, run("describe", "--backup", "20261211T000000Z-beef", "--root", root()));
    assertTrue(err, err.contains("BACKUP_NOT_FOUND"));
  }

  @Test
  public void testDescribeUnsafeBackupIdIsUsageError() throws Exception {
    assertEquals(1, run("describe", "--backup", "../x", "--root", root()));
    assertTrue(err, err.contains("USAGE"));
  }

  @Test
  public void testDescribeJsonKeepsCommandStatus() throws Exception {
    String root = writeBackup(BACKUP_ID, false);

    assertEquals(0, run("describe", "--backup", BACKUP_ID, "--root", root, "--json"));
    JsonNode json = new ObjectMapper().readTree(out);
    assertEquals("SUCCEEDED", json.get("status").asText());
    assertEquals("COMPLETE", json.get("backupStatus").asText());
  }

  @Test
  public void testDescribeShowsCatalogCellsOnlyWithCatalogOption() throws Exception {
    String root = writeBackup(BACKUP_ID, true);

    assertEquals(0, run("describe", "--backup", BACKUP_ID, "--root", root));
    assertTrue(out, out.contains("Backup " + BACKUP_ID));
    assertFalse(out, out.contains("Catalog cells"));

    assertEquals(0, run("describe", "--backup", BACKUP_ID, "--root", root, "--catalog"));
    String catalog = String.join("\n", "Catalog cells (2):",
      "  |SALES|ORDERS|| 0:TABLE_SEQ_NUM ts=1 type=Put value=\\x01",
      "  |SALES|ORDERS||ORDERS_IDX 0:LINK_TYPE ts=1 type=Put value=\\x01");
    assertTrue(out, out.contains(catalog));
  }

  @Test
  public void testDescribeCatalogAsJson() throws Exception {
    String root = writeBackup(BACKUP_ID, true);

    assertEquals(0, run("describe", "--backup", BACKUP_ID, "--root", root, "--catalog", "--json"));
    JsonNode cells = new ObjectMapper().readTree(out).get("catalogCells");
    assertEquals(2, cells.size());
    assertEquals("ORDERS_IDX", cells.get(1).get("columnFamily").asText());
  }

  @Test
  public void testDescribeCatalogWithoutCellsFileIsCorrupt() throws Exception {
    String root = writeBackup(BACKUP_ID, false);

    assertEquals(6, run("describe", "--backup", BACKUP_ID, "--root", root, "--catalog"));
    assertTrue(err, err.contains("BACKUP_CORRUPT"));
  }

  @Test
  public void testDescribeCatalogOfChangedCellsFileIsCorrupt() throws Exception {
    String root = writeBackup(BACKUP_ID, true);
    Path cells = new BackupLayout(new Path(root), BACKUP_ID).catalogCells();
    try (OutputStream o = cells.getFileSystem(new Configuration(false)).create(cells, true)) {
      CellsFile.write(o, "SYSTEM.CATALOG", Collections.emptyList());
    }

    assertEquals(6, run("describe", "--backup", BACKUP_ID, "--root", root, "--catalog"));
    assertTrue(err, err.contains("doesn't match the manifest"));
  }

  @Test
  public void testListMissingRootIsNotFound() throws Exception {
    String missing = new File(tmp.getRoot(), "missing").toURI().toString();
    assertEquals(6, run("list", "--root", missing));
    assertTrue(err, err.contains("BACKUP_NOT_FOUND"));
  }

  @Test
  public void testListOfCompleteBackupDoesNotConnectToHBase() throws Exception {
    String root = writeBackup(BACKUP_ID, false);
    assertEquals(0, run("list", "--root", root));
    assertTrue(out, out.contains(BACKUP_ID));
    assertTrue(out, out.contains("COMPLETE"));
  }

  @Test
  public void testListRootFromConfiguration() throws Exception {
    File root = tmp.newFolder();
    assertTrue(new File(root, "20261211T000000Z-dead").mkdir());
    Configuration conf = new Configuration(false);
    conf.set(BaseCommand.ROOT_PROPERTY, root.toURI().toString());
    assertEquals(0, run(conf, "list"));
    assertTrue(out, out.contains("20261211T000000Z-dead"));
    assertTrue(out, out.contains("INCOMPLETE"));
  }

  @Test
  public void testListJsonPrintsStatusAsText() throws Exception {
    File root = tmp.newFolder();
    assertTrue(new File(root, "20261211T000000Z-dead").mkdir());
    assertEquals(0, run("list", "--root", root.toURI().toString(), "--json"));
    JsonNode backup = new ObjectMapper().readTree(out).get("backups").get(0);
    assertEquals("INCOMPLETE", backup.get("status").asText());
  }

  private String root() throws Exception {
    return tmp.newFolder().toURI().toString();
  }

  private String writeBackup(String id, boolean withCells) throws Exception {
    Path root = new Path(root());
    FileSystem fs = root.getFileSystem(new Configuration(false));
    BackupLayout layout = new BackupLayout(root, id);
    Manifest m = new Manifest();
    m.setFormatVersion(ManifestIO.CURRENT_FORMAT_VERSION);
    m.setBackupId(id);
    SourceInfo source = new SourceInfo();
    source.setCatalogVersion(1);
    m.setSource(source);
    BackupObject table = new BackupObject();
    table.setSchema("SALES");
    table.setName("ORDERS");
    table.setType(ObjectKind.TABLE);
    m.setObjects(Collections.singletonList(table));
    PhysicalTableEntry entry = new PhysicalTableEntry();
    entry.setName("SALES.ORDERS");
    entry.setSnapshot("phx_bkp_" + id + "_SALES.ORDERS");
    m.setPhysicalTables(Collections.singletonList(entry));
    fs.mkdirs(layout.metadataDir());
    if (withCells) {
      byte[] family = Bytes.toBytes("0");
      List<Cell> cells = Arrays.asList(
        new KeyValue(Bytes.toBytes("\0SALES\0ORDERS"), family, Bytes.toBytes("TABLE_SEQ_NUM"), 1L,
          KeyValue.Type.Put, new byte[] { 1 }),
        new KeyValue(Bytes.toBytes("\0SALES\0ORDERS\0\0ORDERS_IDX"), family,
          Bytes.toBytes("LINK_TYPE"), 1L, KeyValue.Type.Put, new byte[] { 1 }));
      MetadataFileEntry cellsEntry = new MetadataFileEntry();
      try (OutputStream o = fs.create(layout.catalogCells())) {
        cellsEntry.setSha256(CellsFile.write(o, "SYSTEM.CATALOG", cells));
      }
      cellsEntry.setCells(cells.size());
      m.setMetadataFiles(Collections.singletonMap(
        layout.metadataDir().getName() + "/" + layout.catalogCells().getName(), cellsEntry));
    }
    ManifestIO.write(fs, layout.manifest(), m);
    return root.toString();
  }

  private int run(String... args) throws Exception {
    return run(new Configuration(false), args);
  }

  private int run(Configuration conf, String... args) throws Exception {
    // unit tests have no cluster: command that connects to HBase fails here, also when local
    // cluster listens on the default port
    conf.set(HConstants.ZOOKEEPER_QUORUM, "127.0.0.1:1");
    ByteArrayOutputStream o = new ByteArrayOutputStream();
    ByteArrayOutputStream e = new ByteArrayOutputStream();
    PhoenixBackupTool tool =
      new PhoenixBackupTool(new PrintStream(o, true, StandardCharsets.UTF_8.name()),
        new PrintStream(e, true, StandardCharsets.UTF_8.name()));
    tool.setConf(conf);
    int exit = tool.run(args);
    out = new String(o.toByteArray(), StandardCharsets.UTF_8);
    err = new String(e.toByteArray(), StandardCharsets.UTF_8);
    return exit;
  }

  private static void assertOptions(String help, String... options) {
    for (String option : options) {
      assertTrue(option + " in\n" + help, help.contains(option));
    }
  }
}
