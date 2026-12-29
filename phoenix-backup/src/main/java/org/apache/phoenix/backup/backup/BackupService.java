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

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotFoundException;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.ShutdownHookManager;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.catalog.CellsFile;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.BackupOptions;
import org.apache.phoenix.backup.model.BackupSet;
import org.apache.phoenix.backup.model.ConsistencyInfo;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.model.MetadataFileEntry;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.SourceInfo;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.backup.model.ToolInfo;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.coprocessorclient.MetaDataProtocol;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.tool.SchemaExtractionProcessor;
import org.apache.phoenix.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;
import org.apache.phoenix.thirdparty.com.google.common.base.MoreObjects;

/**
 * Takes a backup: resolves the tables, snapshots their data, captures their catalog rows, and
 * writes the backup directory with the manifest last. A failure at any step removes the snapshots
 * and the directory, so a backup either is complete or does not exist.
 */
public class BackupService {

  private static final Logger LOG = LoggerFactory.getLogger(BackupService.class);

  private static final String TOOL_NAME = "phoenix-backup";

  private final PhoenixConnection connection;
  private final Configuration fsConf;
  private final BackupSetResolver resolver;

  private Consumer<String> afterSnapshotHook = table -> {
  };

  public BackupService(PhoenixConnection connection) {
    this(connection, connection.getQueryServices().getConfiguration());
  }

  public BackupService(PhoenixConnection connection, Configuration fsConf) {
    this.connection = connection;
    this.fsConf = fsConf;
    this.resolver = new BackupSetResolver(connection);
  }

  // todo: only for tests now
  public void setAfterSnapshotHook(Consumer<String> hook) {
    this.afterSnapshotHook = hook;
  }

  public BackupResult backup(BackupRequest request) throws BackupException {
    validate(request);
    String operationId =
      MoreObjects.firstNonNull(request.getOperationId(), BackupIds.newOperationId());
    checkBackupRootWritable(new Path(request.getRoot()), fsConf);
    if (request.getStorage().contains(StorageMode.EXPORT)) {
      new BackupExporter(fsConf).checkClusterAccess(FsAction.READ);
    }
    if (request.isDryRun()) {
      BackupSet set = resolve(request);
      checkHBaseTables(set);
      return new BackupResult(operationId, null, null, set, set.getWarnings());
    }
    String backupId = BackupIds.newBackupId();

    Admin admin;
    try {
      admin = connection.getQueryServices().getAdmin();
    } catch (SQLException e) {
      throw internalError("cannot connect to HBase: " + e.getMessage(), e);
    }
    Configuration conf = connection.getQueryServices().getConfiguration();
    Runnable cleanUpIfStopped = () -> cleanUpIfStopped(request, backupId, conf);
    ShutdownHookManager.get().addShutdownHook(cleanUpIfStopped,
      FileSystem.SHUTDOWN_HOOK_PRIORITY + 1);

    try {
      LOG.info("Operation {}: backup {} of {}", operationId, backupId, request.getTables());
      return run(request, operationId, backupId, admin, null);
    } finally {
      try {
        ShutdownHookManager.get().removeShutdownHook(cleanUpIfStopped);
      } catch (IllegalStateException e) {
        // Hadoop refuses to remove the hook once JVM is stopping
      }
      try {
        admin.close();
      } catch (IOException e) {
        LOG.warn("Could not close the HBase admin", e);
      }
    }
  }

  private void cleanUpIfStopped(BackupRequest request, String backupId, Configuration conf) {
    BackupLayout layout = new BackupLayout(new Path(request.getRoot()), backupId);
    // use separate connection for hadoop registered hook
    try (Connection hbase = ConnectionFactory.createConnection(conf);
      Admin admin = hbase.getAdmin()) {
      FileSystem fs = layout.backupDir().getFileSystem(fsConf);
      boolean complete = fs.exists(layout.manifest());
      if (complete && request.getStorage().contains(StorageMode.IN_CLUSTER)) {
        return;
      }
      LOG.warn("Backup {} was stopped, removing its snapshots{}", backupId,
        complete ? "" : " and " + layout.backupDir());
      new SnapshotManager(admin).deleteAllOf(backupId);
      if (!complete) {
        deleteQuietly(fs, layout.backupDir());
      }
    } catch (IOException | RuntimeException e) {
      LOG.warn("Backup {} was stopped and could not clean up: delete the snapshots {}{}_* and {}",
        backupId, BackupIds.SNAPSHOT_PREFIX, backupId, layout.backupDir(), e);
    }
  }

  /**
   * Takes the safety backup of a restore, just before the restore replaces the table. The tables
   * must be disabled.
   */
  public BackupResult createSafetyBackup(Path root, String operationId, String backupId,
    BackupSet set, Admin admin) throws BackupException, IOException {
    checkBackupRootWritable(root, fsConf);
    for (String name : set.physicalTablesInSnapshotOrder()) {
      if (!admin.isTableDisabled(TableName.valueOf(name))) {
        throw BackupException.conflictError(name,
          "safety backup requires offline storage", "check the restore disable steps");
      }
    }
    BackupRequest request = new BackupRequest();
    request.setRoot(root.toString());
    request.setStorage(EnumSet.of(StorageMode.IN_CLUSTER));
    request.setMaxAttempts(1);
    discardUnfinished(new BackupLayout(root, backupId), admin);
    return run(request, operationId, backupId, admin, set);
  }

  private void discardUnfinished(BackupLayout layout, Admin admin) throws IOException {
    // killed restore may leave a safety backup without a manifest, which nothing can use
    FileSystem fs = layout.backupDir().getFileSystem(fsConf);
    if (!fs.exists(layout.manifest())) {
      new SnapshotManager(admin).deleteAllOf(layout.backupDir().getName());
      deleteQuietly(fs, layout.backupDir());
    }
  }

  private BackupResult run(BackupRequest request, String operationId, String backupId, Admin admin,
    BackupSet safetyBackupSet) throws BackupException {
    Configuration conf = connection.getQueryServices().getConfiguration();
    Path root = new Path(request.getRoot());
    BackupLayout layout = new BackupLayout(root, backupId);
    FileSystem fs;
    try {
      fs = root.getFileSystem(fsConf);
      if (fs.exists(layout.backupDir())) {
        if (safetyBackupSet != null) {
          throw BackupException.conflictError(layout.backupDir().toString(),
            "a safety backup already exists for this restore",
            "inspect the existing safety backup before resuming the operation");
        }
        throw new BackupException(BackupErrorCode.INTERNAL, layout.backupDir().toString(),
          "the backup directory already exists", "retry, the next backup will have another ID");
      }
    } catch (IOException e) {
      throw storageError(root, e);
    }
    TableName catalogTable = TableLookup.systemCatalog(conf);
    SnapshotManager snapshotManager = new SnapshotManager(admin);
    snapshotManager.setAfterSnapshotHook(afterSnapshotHook);
    MetadataCapture capture = new MetadataCapture(admin.getConnection(), catalogTable);

    try {
      BackupSet set;
      List<PhysicalTableEntry> snapshots;
      List<Cell> cells;
      int attempt = 0;
      while (true) {
        attempt++;
        set = safetyBackupSet == null ? resolve(request) : safetyBackupSet;
        snapshots = snapshotManager.snapshotAll(backupId, set.physicalTablesInSnapshotOrder());
        try {
          checkRegionsCompacted(admin, set);
          cells = capture.capture(set);
          break;
        } catch (BackupException e) {
          snapshotManager.deleteQuietly(snapshotNames(snapshots));
          if (
            e.getCode() != BackupErrorCode.DDL_DURING_BACKUP || attempt >= request.getMaxAttempts()
          ) {
            throw e;
          }
          LOG.warn("Attempt {} of {} of backup {}: {}, trying again...", attempt,
            request.getMaxAttempts(), backupId, e.getMessage());
        } catch (Throwable t) {
          snapshotManager.deleteQuietly(snapshotNames(snapshots));
          throw internalError("cannot capture the catalog: " + BackupException.messageOf(t), t);
        }
      }

      try {
        Manifest manifest = write(fs, layout, request, backupId, set, snapshots, cells, attempt,
          catalogTable, admin, conf);
        if (!request.getStorage().contains(StorageMode.IN_CLUSTER)) {
          // not IN_CLUSTER, so snapshots were only needed for the export
          snapshotManager.deleteQuietly(snapshotNames(snapshots));
        }
        List<String> warnings = new ArrayList<>(set.getWarnings());
        warnings.addAll(SnapshotManager.notDeletedWarnings(snapshotManager.getLeftBehind()));
        LOG.info("Operation {}: backup {} complete in {}", operationId, backupId,
          layout.backupDir());
        return new BackupResult(operationId, backupId, manifest, set, warnings);
      } catch (Throwable t) {
        deleteQuietly(fs, layout.backupDir());
        snapshotManager.deleteQuietly(snapshotNames(snapshots));
        if (t instanceof BackupException) {
          throw (BackupException) t;
        }
        throw storageError(layout.backupDir(), t);
      }
    } catch (BackupException e) {
      throw snapshotManager.withLeftBehind(e);
    }
  }

  private void checkHBaseTables(BackupSet set) throws BackupException {
    try (Admin admin = connection.getQueryServices().getAdmin()) {
      for (String name : set.physicalTablesInSnapshotOrder()) {
        BackupPreconditions.checkNotBeingRestored(descriptorOf(admin, name));
      }
      checkRegionsCompacted(admin, set);
    } catch (IOException | SQLException e) {
      throw internalError("cannot check the HBase tables: " + e.getMessage(), e);
    }
  }

  private static TableDescriptor descriptorOf(Admin admin, String table)
    throws IOException, BackupException {
    try {
      return admin.getDescriptor(TableName.valueOf(table));
    } catch (TableNotFoundException e) {
      throw BackupPreconditions.missingTableError(table, e);
    }
  }

  private static void checkRegionsCompacted(Admin admin, BackupSet set)
    throws IOException, BackupException {
    Set<String> tablesWithLocalIndexes = set.getObjects().stream()
      .filter(BackupObject::isLocalIndex).map(BackupObject::getPhysicalTable)
      .collect(Collectors.toSet());
    for (String table : tablesWithLocalIndexes) {
      BackupPreconditions.checkRegionsCompacted(admin.getConnection(), TableName.valueOf(table));
    }
  }

  private Manifest write(FileSystem fs, BackupLayout layout, BackupRequest request, String backupId,
    BackupSet set, List<PhysicalTableEntry> snapshots, List<Cell> cells, int attempts,
    TableName catalogTable, Admin admin, Configuration conf) throws IOException, BackupException {
    if (!fs.mkdirs(layout.metadataDir())) {
      throw new IOException("cannot create " + layout.metadataDir());
    }
    String sha256;
    try (OutputStream out = fs.create(layout.catalogCells(), false)) {
      sha256 = CellsFile.write(out, catalogTable.getNameAsString(), cells);
    }
    writeString(fs, layout.schemaSql(), schemaSql(backupId, set, conf));
    if (request.getStorage().contains(StorageMode.EXPORT)) {
      Path dataDir = fs.makeQualified(layout.dataDir());
      BackupExporter exporter = new BackupExporter(fsConf);
      for (PhysicalTableEntry t : snapshots) {
        LOG.info("Backup {}: exporting snapshot {} to {}", backupId, t.getSnapshot(), dataDir);
        exporter.export(t.getSnapshot(), dataDir);
      }
    }

    Manifest manifest = new Manifest();
    manifest.setFormatVersion(ManifestIO.CURRENT_FORMAT_VERSION);
    manifest.setBackupId(backupId);
    manifest.setCreatedAt(Instant.now().toString());
    manifest.setCreatedBy(currentUser());

    ToolInfo tool = new ToolInfo();
    tool.setName(TOOL_NAME);
    tool.setVersion(MetaDataProtocol.CURRENT_CLIENT_VERSION);
    manifest.setTool(tool);
    manifest.setSource(source(admin));

    BackupOptions options = new BackupOptions();
    List<String> tables =
      set.getObjects().stream().filter(o -> o.getType().equals(ObjectKind.TABLE))
        .map(o -> o.ref().getFullName()).collect(Collectors.toList());

    options.setTables(tables);
    options.setTenants("ALL");
    options.setSequences(Collections.emptyList());
    options.setIndexData(true);
    options.setStorage(request.getStorage());

    manifest.setOptions(options);
    manifest.setObjects(set.getObjects());
    manifest.setPhysicalTables(snapshots);
    manifest.setSequences(Collections.emptyList());

    Map<String, MetadataFileEntry> files = new TreeMap<>();
    MetadataFileEntry cellsEntry = new MetadataFileEntry();
    cellsEntry.setCells(cells.size());
    cellsEntry.setSha256(sha256);
    files.put(layout.metadataDir().getName() + "/" + layout.catalogCells().getName(), cellsEntry);
    manifest.setMetadataFiles(files);

    ConsistencyInfo consistency = new ConsistencyInfo();
    consistency.setAttempts(attempts);
    consistency.setDdlDetectedDuringBackup(attempts > 1);

    manifest.setConsistency(consistency);
    manifest.setWarnings(set.getWarnings());

    ManifestIO.write(fs, layout.manifest(), manifest);
    return manifest;
  }

  private SourceInfo source(Admin admin) throws IOException, BackupException {
    ClusterMetrics metrics = admin.getClusterMetrics(
      EnumSet.of(ClusterMetrics.Option.CLUSTER_ID, ClusterMetrics.Option.HBASE_VERSION));
    SourceInfo source = new SourceInfo();
    source.setClusterId(metrics.getClusterId());
    source.setHbaseVersion(metrics.getHBaseVersion());
    source.setPhoenixVersion(MetaDataProtocol.CURRENT_CLIENT_VERSION);
    try {
      source.setCatalogVersion(CatalogRows.catalogVersion(connection));
    } catch (SQLException e) {
      throw internalError("cannot read the version of SYSTEM.CATALOG: " + e.getMessage(), e);
    }
    source.setNamespaceMapping(SchemaUtil.isNamespaceMappingEnabled(PTableType.TABLE,
      connection.getQueryServices().getConfiguration()));
    return source;
  }

  /** Return human-readable DDL string, usually useful for debug */
  private static String schemaSql(String backupId, BackupSet set, Configuration conf) {
    StringBuilder sql = new StringBuilder();
    sql.append("-- Phoenix DDL of the objects in backup ").append(backupId)
      .append(", for reading only.\n")
      .append("-- Clone and restore use metadata/system-catalog.cells.pb, not this file.\n");
    for (BackupObject obj : set.getObjects()) {
      sql.append("\n-- ").append(obj.ref().getFullName()).append('\n');
      try {
        String ddl =
          new SchemaExtractionProcessor(null, conf, quoted(obj.getSchema()), quoted(obj.getName()))
            .process();
        if (ddl == null) {
          sql.append("-- no DDL for this object\n");
        } else {
          sql.append(ddl).append(";\n");
        }
      } catch (Exception e) {
        LOG.warn("Could not extract the DDL of {}", obj.ref().getFullName(), e);
        sql.append("-- could not extract the DDL: ")
          .append(String.valueOf(e.getMessage()).replace('\n', ' ')).append('\n');
      }
    }
    return sql.toString();
  }

  static String quoted(String name) {
    return name == null ? null : SchemaUtil.getEscapedArgument(name);
  }

  private static void validate(BackupRequest request) throws BackupException {
    if (request.getMaxAttempts() < 1) {
      throw usageError("max attempts is " + request.getMaxAttempts(), "must be positive");
    }
    if (!request.isDryRun() && (request.getRoot() == null || request.getRoot().isEmpty())) {
      throw usageError("no backup root passed", "pass the directory to write backups");
    }
    if (request.getStorage() == null || request.getStorage().isEmpty()) {
      throw usageError("no storage mode passed",
        "use storage " + StorageMode.EXPORT + ", " + StorageMode.IN_CLUSTER + " or both");
    }
  }

  private BackupSet resolve(BackupRequest request) throws BackupException {
    try {
      return resolver
        .resolve(MoreObjects.firstNonNull(request.getTables(), Collections.emptyList()));
    } catch (SQLException e) {
      throw internalError("cannot read table metadata: " + e.getMessage(), e);
    }
  }

  private static List<String> snapshotNames(List<PhysicalTableEntry> snapshots) {
    return snapshots.stream().map(PhysicalTableEntry::getSnapshot).collect(Collectors.toList());
  }

  private static void writeString(FileSystem fs, Path path, String text) throws IOException {
    try (OutputStream out = fs.create(path, false)) {
      out.write(text.getBytes(StandardCharsets.UTF_8));
    }
  }

  private static void deleteQuietly(FileSystem fs, Path dir) {
    try {
      if (fs.exists(dir) && !fs.delete(dir, true)) {
        LOG.warn("Could not delete {}", dir);
      }
    } catch (IOException e) {
      LOG.warn("Could not delete {}", dir, e);
    }
  }

  private static String currentUser() {
    try {
      return UserGroupInformation.getCurrentUser().getShortUserName();
    } catch (IOException e) {
      return System.getProperty("user.name");
    }
  }

  /** Checks the backup root or, if it doesn't exist yet, the nearest parent it will be made in. */
  @VisibleForTesting
  static void checkBackupRootWritable(Path root, Configuration fsConf) throws BackupException {
    try {
      FileSystem fs = root.getFileSystem(fsConf);
      Path existing = fs.makeQualified(root);
      while (!fs.exists(existing) && existing.getParent() != null) {
        existing = existing.getParent();
      }
      if (!fs.getFileStatus(existing).isDirectory()) {
        throw BackupException.preconditionError(root.toString(),
          existing + " is not a directory", "give a directory as the backup root");
      }
      fs.access(existing, FsAction.WRITE);
    } catch (IOException e) {
      throw storageError(root, e);
    }
  }

  private static BackupException storageError(Path path, Throwable e) {
    if (e instanceof AccessControlException) {
      return BackupException.permissionDenied(path.toString(), "cannot write the backup", e,
        "run as a user who can write to the backup root");
    }
    return new BackupException(BackupErrorCode.INTERNAL, path.toString(),
      "cannot write the backup: " + BackupException.messageOf(e),
      "check the backup root file system, then retry", e);
  }

  private static BackupException usageError(String message, String nextStep) {
    return new BackupException(BackupErrorCode.USAGE, null, message, nextStep);
  }

  private static BackupException internalError(String message, Throwable cause) {
    return new BackupException(BackupErrorCode.INTERNAL, null, message,
      "check that HBase and Phoenix are available, then retry", cause);
  }
}
