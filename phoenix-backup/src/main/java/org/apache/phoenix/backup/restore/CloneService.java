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
package org.apache.phoenix.backup.restore;

import java.io.IOException;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.*;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableExistsException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.snapshot.SnapshotDoesNotExistException;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.security.AccessControlException;
import org.apache.phoenix.backup.backup.BackupExporter;
import org.apache.phoenix.backup.backup.BackupPreconditions;
import org.apache.phoenix.backup.backup.SnapshotManager;
import org.apache.phoenix.backup.catalog.CellsFile;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ManifestIO;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.backup.storage.BackupLayout;
import org.apache.phoenix.backup.verify.TableVerifier;
import org.apache.phoenix.backup.verify.VerifyReport;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.schema.PNameFactory;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.SequenceAlreadyExistsException;
import org.apache.phoenix.schema.SequenceKey;
import org.apache.phoenix.schema.SequenceNotFoundException;
import org.apache.phoenix.schema.TableNotFoundException;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.MetaDataUtil;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.base.MoreObjects;

/**
 * Clones backed-up table and its indexes under new names: reads the backup, plans the clone, runs
 * its steps, and removes what it created if a step fails.
 */
public class CloneService {

  private static final Logger LOG = LoggerFactory.getLogger(CloneService.class);

  private static final byte[] OBJECT_RANGE_END = new byte[] { 1 };

  @FunctionalInterface
  private interface PrivateConnectionFactory {
    /**
     * Opens the clone own connection. It has no default schema, as the clone uses exact names, and
     * its commits and rollbacks don't touch the caller's uncommitted writes: Phoenix DROP TABLE
     * commits its connection. The caller connection isn't kept, so the clone can't use it.
     */

    PhoenixConnection open() throws SQLException;
  }

  private final PrivateConnectionFactory privateConnection;
  private final Configuration fsConf;

  private Consumer<ClonePlan.Step> afterStepHook = step -> {
  };

  public CloneService(PhoenixConnection connection, Configuration fsConf) {
    this.privateConnection = () -> {
      Properties info = connection.getClientInfo();
      info.setProperty(QueryServices.SCHEMA_ATTRIB, "");
      PhoenixConnection own =
        new PhoenixConnection(connection.getQueryServices(), connection.getURL(), info);
      own.setSchema(null);
      return own;
    };
    this.fsConf = fsConf;
  }

  /** For tests */
  public void setAfterStepHook(Consumer<ClonePlan.Step> hook) {
    this.afterStepHook = hook;
  }

  public CloneResult clone(CloneRequest req) throws BackupException {
    validate(req);
    BackupLayout layout = new BackupLayout(new Path(req.getBackupRootDir()), req.getBackupId());

    Manifest manifest;
    List<Cell> cells;
    try {
      FileSystem fs = layout.backupDir().getFileSystem(fsConf);
      manifest = readManifest(fs, layout);
      cells = CellsFile.readChecked(fs, layout, manifest, "clone from another backup");
    } catch (AccessControlException e) {
      throw BackupException.permissionDenied(req.getBackupId(),
        "cannot read backup " + req.getBackupId() + " under " + req.getBackupRootDir(), e,
        "run as a user who can read the backup root");
    } catch (IOException e) {
      throw new BackupException(
        BackupErrorCode.INTERNAL, req.getBackupId(), "cannot read backup " + req.getBackupId()
          + " under " + req.getBackupRootDir() + ": " + e.getMessage(),
        "check that the backup root is reachable, then clone again", e);
    }
    PhoenixConnection connection;
    try {
      connection = privateConnection.open();
    } catch (SQLException e) {
      throw new BackupException(BackupErrorCode.INTERNAL, null,
        "cannot open a Phoenix connection: " + e.getMessage(),
        "check the cluster is reachable, then clone again", e);
    }
    try {
      return clone(req, manifest, cells, connection);
    } finally {
      // closed apart: failed close doesn't undo the clone
      try {
        connection.close();
      } catch (SQLException e) {
        LOG.warn("Could not close the clone's Phoenix connection", e);
      }
    }
  }

  private CloneResult clone(CloneRequest req, Manifest manifest, List<Cell> cells,
    PhoenixConnection connection) throws BackupException {
    String operationId = MoreObjects.firstNonNull(req.getOperationId(), BackupIds.newOperationId());
    boolean namespaceMapped = SchemaUtil.isNamespaceMappingEnabled(PTableType.TABLE,
      connection.getQueryServices().getConfiguration());
    NameMapper nameMapper = NameMapper.build(manifest, req.getSourceTable(), req.getTargetTable(),
      req.getNameOverrides(), namespaceMapped);
    checkCatalogRows(cells, manifest, nameMapper);

    Admin admin = null;
    try {
      admin = connection.getQueryServices().getAdmin();
      ClonePlanner clonePlanner = new ClonePlanner(connection, admin, fsConf);
      ClonePlan plan = clonePlanner.plan(req, manifest, nameMapper, operationId);
      LOG.info("Clone {}: {} of backup {} to {}{}:\n{}", operationId,
        nameMapper.getBackupTable().getFullName(), req.getBackupId(),
        nameMapper.getCloneTable().getFullName(), req.isDryRun() ? " (dry run)" : "", plan.print());
      if (req.isDryRun()) {
        return new CloneResult(operationId, plan, null, Collections.emptyMap(),
          Collections.emptyList());
      }

      Execution exec = new Execution(connection, operationId, manifest, nameMapper, cells, admin);
      ClonePlan.Step currStep = null;
      try {
        for (ClonePlan.Step step : plan.getSteps()) {
          currStep = step;
          LOG.info("Clone {}: {}", operationId, step);
          exec.run(step);
          afterStepHook.accept(step);
        }
      } catch (Exception e) {
        BackupException failure = failure(e, currStep);
        LOG.error("Clone {} failed at {}, will rollback", operationId, currStep, failure);
        exec.rollback(failure);
        throw failure;
      }
      List<String> notDeleted = exec.deleteImportedSnapshots();
      LOG.info("Clone {}: done, {} objects", operationId, exec.createdObjects.size());
      return new CloneResult(operationId, plan, exec.report, exec.createdObjects,
        SnapshotManager.notDeletedWarnings(notDeleted));
    } catch (SQLException e) {
      throw new BackupException(BackupErrorCode.INTERNAL, null,
        "cannot plan the clone: " + e.getMessage(),
        "check the cluster is reachable, then clone again", e);
    } finally {
      // separate close call to not affect clone
      if (admin != null) {
        try {
          admin.close();
        } catch (IOException e) {
          LOG.warn("Clone {}: could not close the HBase admin", operationId, e);
        }
      }
    }
  }

  /** The error of a failed clone whose rollback couldn't remove everything */
  static BackupException leftObjectsAfterRollback(BackupException failure, String targetTable,
    List<String> notRemoved, String nextStep) {
    return new BackupException(BackupErrorCode.PARTIAL, targetTable,
      failure.getReason() + ". the rollback left " + String.join(", ", notRemoved), nextStep,
      failure);
  }

  private final class Execution {
    private final PhoenixConnection connection;
    private final String operationId;
    private final NameMapper nameMapper;
    private final List<Cell> cells;
    private final Admin admin;

    private final MetadataWriter metadataWriter;

    private final Map<String, BackupObject> backupFullName2Object;
    private final String targetTable;
    private final String targetDataPhysical;
    private final List<String> plannedIndexes;

    private final List<String> importedSnapshots = new ArrayList<>();
    private final List<TableName> clonedHBaseTables = new ArrayList<>();
    private final Map<String, String> createdObjects = new LinkedHashMap<>();

    private boolean dropTableOnRollback;
    private boolean targetAlreadyExists;
    private SequenceKey sequenceCreated;
    private Map<String, Put> indexLinks;
    private PTable parentTable;
    private VerifyReport report;

    Execution(PhoenixConnection connection, String operationId, Manifest manifest,
      NameMapper nameMapper, List<Cell> cells, Admin admin) {
      this.connection = connection;
      this.metadataWriter = new MetadataWriter(connection);
      this.operationId = operationId;
      this.nameMapper = nameMapper;
      this.cells = cells;
      this.admin = admin;
      this.backupFullName2Object = manifest.getObjects().stream()
        .filter(obj -> nameMapper.backupObjName2CloneObjName().containsKey(obj.ref()))
        .collect(Collectors.toMap(obj -> obj.ref().getFullName(), Function.identity()));
      this.targetTable = nameMapper.getCloneTable().getFullName();
      this.targetDataPhysical =
        SchemaUtil.getPhysicalHBaseTableName(nameMapper.getCloneTable().getSchema(),
          nameMapper.getCloneTable().getName(), nameMapper.isNamespaceMapped()).getString();
      this.plannedIndexes = CloneService.plannedIndexes(manifest, nameMapper);
    }

    void run(ClonePlan.Step step) throws BackupException, IOException, SQLException {
      switch (step.getKind()) {
        case IMPORT_SNAPSHOT:
          // the name holds the operation ID: a snapshot that already has it isn't this clone's,
          // so it isn't recorded and the rollback keeps it
          if (snapshotExists(admin, step.getTarget())) {
            throw new BackupException(BackupErrorCode.CONFLICT, step.getTarget(),
              "snapshot " + step.getTarget() + " already exists",
              "clone again with another operation ID");
          }
          importedSnapshots.add(step.getTarget());
          Path snapshotDir = new Path(step.getSource());
          new BackupExporter(fsConf).importSnapshot(snapshotDir.getName(),
            snapshotDir.getParent().getParent(), step.getTarget());
          break;
        case CLONE_SNAPSHOT:
          cloneSnapshot(step);
          break;
        case WRITE_METADATA:
          writeMetadata(step);
          break;
        case CREATE_INDEX_ID_SEQUENCE:
          createIndexIdSequence(step);
          break;
        case VERIFY:
          verify(step);
          break;
        default:
          throw new IllegalStateException("unknown step " + step.getKind());
      }
    }

    private void cloneSnapshot(ClonePlan.Step step) throws BackupException, IOException {
      TableName table = TableName.valueOf(step.getTarget());
      clonedHBaseTables.add(table);
      try {
        admin.cloneSnapshot(step.getSource(), table);
      } catch (TableExistsException e) {
        // remove it only if the same table already exists
        clonedHBaseTables.remove(table);
        throw new BackupException(BackupErrorCode.CONFLICT, step.getTarget(),
          "HBase table " + table + " was created by someone else during the clone",
          "choose another target name, then clone again", e);
      }

      // clone_snapshot copies the source DATA_TABLE_NAME. Phoenix reads it on region split and
      // merge to find the local index definitions, so it must name the clone
      TableDescriptor descriptor = admin.getDescriptor(table);
      byte[] dataTable = descriptor.getValue(MetaDataUtil.DATA_TABLE_NAME_PROP_BYTES);
      if (dataTable != null && !Bytes.toString(dataTable).equals(targetDataPhysical)) {
        admin.modifyTable(TableDescriptorBuilder.newBuilder(descriptor)
          .setValue(MetaDataUtil.DATA_TABLE_NAME_PROP_BYTES, Bytes.toBytes(targetDataPhysical))
          .build());
      }
    }

    private void writeMetadata(ClonePlan.Step step) throws BackupException, SQLException {
      BackupObject source = backupFullName2Object.get(step.getSource());
      ObjectRef target = nameMapper.getCloneObjName(source.ref());
      List<Mutation> rows = CatalogRowRewriter.rewrite(cellsOf(cells, source.ref()), nameMapper);
      BackupObject targetObject = toCloneObject(source, target);
      if (source.getType() == ObjectKind.TABLE) {
        indexLinks = CatalogRowRewriter.extractIndexLinks(rows);
        dropTableOnRollback = true;
        try {
          parentTable = metadataWriter.create(rows, targetObject, null);
        } catch (BackupException e) {
          if (e.getCode() == BackupErrorCode.CONFLICT) {
            // someone else own that table, do not drop it
            dropTableOnRollback = false;
            targetAlreadyExists = true;
          }
          throw e;
        }
      } else {
        Put link = indexLinks.remove(target.getName());
        if (link == null) {
          throw missingIndexLink(nameMapper, source);
        }
        rows.add(link);
        // parent index row must be last
        rows.add(CatalogRowRewriter.indexParentRow(nameMapper.getCloneTable(),
          parentTable.getSequenceNumber()));

        try {
          metadataWriter.create(rows, targetObject, parentTable);
        } catch (BackupException e) {
          if (e.getCode() == BackupErrorCode.CONFLICT) {
            targetAlreadyExists = true;
          }
          throw e;
        }
        parentTable = PhoenixRuntime.getTableNoCache(connection, targetTable);
      }
      createdObjects.put(source.ref().getFullName(), target.getFullName());
    }

    private void createIndexIdSequence(ClonePlan.Step step) throws BackupException, SQLException {
      long maxLocalIndexId = PhoenixRuntime.getTableNoCache(connection, targetTable).getIndexes()
        .stream().filter(index -> PTable.IndexType.LOCAL.equals(index.getIndexType()))
        .mapToLong(PTable::getViewIndexId).max().orElseThrow(() -> new IllegalStateException(
          "planned sequence " + step.getTarget() + ", but " + targetTable + " has no local index"));

      ConnectionQueryServices queryService = connection.getQueryServices();
      SequenceKey key =
        MetaDataUtil.getViewIndexSequenceKey(null, PNameFactory.newName(targetDataPhysical),
          queryService.getSequenceSaltBuckets(), nameMapper.isNamespaceMapped());
      String name = SchemaUtil.getTableName(key.getSchemaName(), key.getSequenceName());
      if (!name.equals(step.getTarget())) {
        throw new IllegalStateException("planned sequence " + step.getTarget() + ", found " + name);
      }

      try {
        queryService.createSequence(key.getTenantId(), key.getSchemaName(), key.getSequenceName(),
          maxLocalIndexId + 1, 1, 1, Long.MIN_VALUE, Long.MAX_VALUE, false,
          HConstants.LATEST_TIMESTAMP);
      } catch (SequenceAlreadyExistsException e) {
        throw new BackupException(BackupErrorCode.CONFLICT, name,
          "sequence " + name + " was created by someone else during the clone",
          "choose another target name, then clone again", e);
      }
      sequenceCreated = key;
    }

    private void verify(ClonePlan.Step step) throws BackupException, SQLException {
      TableVerifier verifier = new TableVerifier(connection, fsConf);
      VerifyReport verifyReport =
        verifier.verify(SchemaUtil.getEscapedFullTableName(step.getTarget()));
      PTable table = PhoenixRuntime.getTableNoCache(connection, step.getTarget());
      if (!BackupPreconditions.hasTtl(table)) {
        verifyReport.requireEqualCounts();
      }
      // the backup's indexes were all ACTIVE: one that isn't, or is gone, was changed during the
      // clone
      verifyReport.requireAllIndexes();
      verifyReport.requireIndexes(plannedIndexes);
      verifyReport.warnings().forEach(w -> LOG.warn("Clone {}: {}", operationId, w));
      if (!verifyReport.passed()) {
        List<VerifyReport.IndexResult> results = new ArrayList<>();
        for (VerifyReport.IndexResult indexResult : verifyReport.getIndexes()) {
          if (indexResult.passed() || PTable.IndexType.LOCAL.name().equals(indexResult.getType())) {
            results.add(indexResult);
            continue;
          }
          PTable index = requireIndex(table, indexResult.getIndex());
          LOG.warn(
            "Clone {}: index {} doesn't match the table ({} missing, {} invalid, {} extra"
              + " rows). trying to rebuild them...",
            operationId, indexResult.getIndex(), indexResult.getMissing(), indexResult.getInvalid(),
            indexResult.getExtra());
          verifier.rebuildIndex(table, index);
          VerifyReport.IndexResult again = verifier.verifyIndex(table, index);
          again.setRebuilt(true);
          results.add(again);
        }
        verifyReport.setIndexes(results);
      }

      if (!verifyReport.passed()) {
        throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, step.getTarget(),
          "the clone doesn't match the backup: " + String.join("; ", verifyReport.errors()),
          "clone from another backup");
      }
      report = verifyReport;
    }

    /** Returns the snapshots it could not delete */
    private List<String> deleteImportedSnapshots() {
      return new SnapshotManager(admin).deleteQuietly(importedSnapshots);
    }

    void rollback(BackupException failure) throws BackupException {
      List<String> notRemoved = new ArrayList<>();
      // keep the cloned HBase tables if they may be someone else's, or the clone's table uses them
      boolean keepHBaseTables = targetAlreadyExists;
      if (dropTableOnRollback) {
        try (Statement stmt = connection.createStatement()) {
          stmt.execute(
            "DROP TABLE IF EXISTS " + SchemaUtil.getEscapedFullTableName(targetTable) + " CASCADE");
        } catch (SQLException e) {
          LOG.warn("Clone {}: rollback cannot drop {}", operationId, targetTable, e);
          notRemoved.add("table " + targetTable);
          keepHBaseTables = true;
        }
      }
      if (!keepHBaseTables) {
        // someone may have created an object with a clone name before the clone did: Phoenix then
        // uses the cloned HBase table for it
        List<String> taken = namesTakenByOthers(connection,
          nameMapper.backupObjName2CloneObjName().values(), createdObjects.values());
        if (!taken.isEmpty()) {
          LOG.warn(
            "Clone {}: {} created by someone else during the clone, the HBase tables are kept",
            operationId, taken);
          keepHBaseTables = true;
          targetAlreadyExists = true;
        }
      }
      for (int i = clonedHBaseTables.size() - 1; i >= 0; i--) {
        TableName table = clonedHBaseTables.get(i);
        try {
          if (admin.tableExists(table)) {
            if (keepHBaseTables) {
              notRemoved.add("HBase table " + table);
            } else {
              if (admin.isTableEnabled(table)) {
                admin.disableTable(table);
              }
              admin.deleteTable(table);
            }
          }
        } catch (IOException e) {
          LOG.warn("Clone {}: rollback cannot delete HBase table {}", operationId, table, e);
          notRemoved.add("HBase table " + table);
        }
      }
      if (sequenceCreated != null) {
        String seqName = SchemaUtil.getTableName(sequenceCreated.getSchemaName(),
          sequenceCreated.getSequenceName());
        try {
          connection.getQueryServices().dropSequence(sequenceCreated.getTenantId(),
            sequenceCreated.getSchemaName(), sequenceCreated.getSequenceName(),
            HConstants.LATEST_TIMESTAMP);
        } catch (SequenceNotFoundException e) {
          // DROP TABLE already dropped it
        } catch (SQLException e) {
          LOG.warn("Clone {}: rollback cannot drop sequence {}", operationId, seqName, e);
          notRemoved.add("sequence " + seqName);
        }
      }
      for (String snapshot : importedSnapshots) {
        try {
          admin.deleteSnapshot(snapshot);
        } catch (SnapshotDoesNotExistException e) {
          // the import failed before the snapshot was complete
        } catch (IOException e) {
          LOG.warn("Clone {}: rollback cannot delete snapshot {}", operationId, snapshot, e);
          notRemoved.add("snapshot " + snapshot);
        }
      }
      if (!notRemoved.isEmpty()) {
        String nextStep = targetAlreadyExists
          ? "an object with the clone's name was created during the clone and may use the HBase"
            + " tables left: check them before removing them (operation " + operationId
            + " in the log)"
          : "remove them manually (operation " + operationId + " in the log), then clone again";
        throw leftObjectsAfterRollback(failure, targetTable, notRemoved, nextStep);
      }
      LOG.info("Clone {}: rollback completed", operationId);
    }

    private BackupObject toCloneObject(BackupObject backupObject, ObjectRef cloneObjName) {
      BackupObject o = new BackupObject();
      o.setTenantId(cloneObjName.getTenantId());
      o.setSchema(cloneObjName.getSchema());
      o.setName(cloneObjName.getName());
      o.setType(backupObject.getType());
      o.setIndexType(backupObject.getIndexType());
      o.setPhysicalTable(PTable.IndexType.LOCAL.name().equals(backupObject.getIndexType())
        ? targetDataPhysical
        : nameMapper.getClonePhysicalName(backupObject.getPhysicalTable()));
      return o;
    }
  }

  /**
   * Rewrites the catalog rows of every object before anything is created, so that rows that can't
   * be cloned, or an index without its link, fail the dry run and the plan, not the clone half-way.
   */
  static void checkCatalogRows(List<Cell> cells, Manifest manifest, NameMapper nameMapper)
    throws BackupException {
    Map<String, Put> indexLinks = Collections.emptyMap();
    List<BackupObject> indexes = new ArrayList<>();
    for (BackupObject obj : manifest.getObjects()) {
      if (!nameMapper.backupObjName2CloneObjName().containsKey(obj.ref())) {
        continue;
      }
      List<Mutation> rows;
      try {
        rows = CatalogRowRewriter.rewrite(cellsOf(cells, obj.ref()), nameMapper);
      } catch (IllegalArgumentException e) {
        throw new BackupException(
          BackupErrorCode.BACKUP_CORRUPT, obj.ref().getFullName(), "the backed-up catalog rows of "
            + obj.ref().getFullName() + " can't be cloned: " + e.getMessage(),
          "clone from another backup", e);
      }
      if (obj.getType() == ObjectKind.TABLE) {
        indexLinks = CatalogRowRewriter.extractIndexLinks(rows);
      } else {
        indexes.add(obj);
      }
    }
    for (BackupObject index : indexes) {
      if (!indexLinks.containsKey(nameMapper.getCloneObjName(index.ref()).getName())) {
        throw missingIndexLink(nameMapper, index);
      }
    }
  }

  static boolean snapshotExists(Admin admin, String name) throws IOException {
    return admin.listSnapshots(Pattern.compile(Pattern.quote(name))).stream()
      .anyMatch(snapshot -> snapshot.getName().equals(name));
  }

  static List<String> plannedIndexes(Manifest manifest, NameMapper nameMapper) {
    return manifest.getObjects().stream()
      .filter(obj -> obj.getType() == ObjectKind.INDEX
        && nameMapper.backupObjName2CloneObjName().containsKey(obj.ref()))
      .map(obj -> nameMapper.getCloneObjName(obj.ref()).getFullName()).collect(Collectors.toList());
  }

  static List<String> namesTakenByOthers(PhoenixConnection connection,
    Collection<ObjectRef> cloneNames, Collection<String> createdNames) {
    List<String> taken = new ArrayList<>();
    for (ObjectRef name : cloneNames) {
      if (createdNames.contains(name.getFullName())) {
        continue;
      }
      try {
        PhoenixRuntime.getTableNoCache(connection, name.getFullName());
        taken.add(name.getFullName());
      } catch (TableNotFoundException e) {
        // nobody has it
      } catch (SQLException e) {
        LOG.warn("Cannot check whether {} exists", name.getFullName(), e);
        taken.add(name.getFullName());
      }
    }
    return taken;
  }

  private static BackupException missingIndexLink(NameMapper nameMapper, BackupObject index) {
    return new BackupException(BackupErrorCode.BACKUP_CORRUPT, index.ref().getFullName(),
      "the backup rows of " + nameMapper.getBackupTable().getFullName()
        + " have no link to index " + index.ref().getFullName(),
      "clone from another backup");
  }

  private static List<Cell> cellsOf(List<Cell> cells, ObjectRef ref) {
    byte[] start = ref.catalogKey();
    byte[] end = ByteUtil.concat(start, OBJECT_RANGE_END);
    List<Cell> result = new ArrayList<>();
    for (Cell cell : cells) {
      byte[] row = CellUtil.cloneRow(cell);
      if (Bytes.compareTo(row, start) >= 0 && Bytes.compareTo(row, end) < 0) {
        result.add(cell);
      }
    }
    return result;
  }

  private static PTable requireIndex(PTable table, String name) {
    return table.getIndexes().stream().filter(index -> index.getName().getString().equals(name))
      .findFirst()
      .orElseThrow(() -> new IllegalStateException(table.getName() + " has no index " + name));
  }

  private static Manifest readManifest(FileSystem fs, BackupLayout layout)
    throws IOException, BackupException {
    if (!fs.exists(layout.manifest())) {
      throw new BackupException(BackupErrorCode.BACKUP_NOT_FOUND, layout.backupDir().getName(),
        "no backup manifest at " + layout.manifest(),
        "check the backup root and ID: backup directory without manifest means that backup was "
          + "not completed successfully");
    }
    return ManifestIO.read(fs, layout.manifest());
  }

  private static BackupException failure(Exception e, ClonePlan.Step step) {
    if (e instanceof BackupException) {
      return (BackupException) e;
    }
    return new BackupException(BackupErrorCode.INTERNAL, step == null ? null : step.getTarget(),
      "clone step " + step + " failed: " + e.getMessage(),
      "see the log for the cause. clone was rolled back, try clone again", e);
  }

  private static void validate(CloneRequest request) throws BackupException {
    if (StringUtils.isEmpty(request.getBackupRootDir())) {
      throw usageError("no backup root given", "give the directory the backup was written under");
    }
    if (StringUtils.isEmpty(request.getBackupId())) {
      throw usageError("no backup ID given", "give the ID of the backup to clone from");
    }
    try {
      new BackupLayout(new Path(request.getBackupRootDir()), request.getBackupId());
    } catch (IllegalArgumentException e) {
      throw usageError(e.getMessage(), "give a backup ID as 'list' shows it");
    }
  }

  private static BackupException usageError(String message, String nextStep) {
    return new BackupException(BackupErrorCode.USAGE, null, message, nextStep);
  }
}
