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
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.TableExistsException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.security.AccessControlException;
import org.apache.phoenix.backup.backup.BackupExporter;
import org.apache.phoenix.backup.backup.SnapshotManager;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.catalog.CellsFile;
import org.apache.phoenix.backup.catalog.TableLookup;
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
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.SequenceAlreadyExistsException;
import org.apache.phoenix.schema.SequenceKey;
import org.apache.phoenix.util.MetaDataUtil;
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
      manifest = ManifestIO.read(fs, layout.manifest());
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
        exec.allowWrites();
      } catch (Throwable t) {
        BackupException failure = failure(t, currStep);
        LOG.error("Clone {} failed at {}, will rollback", operationId, currStep, failure);
        exec.rollback(failure);
        throw failure;
      }
      List<String> notDeleted = exec.deleteImportedSnapshots();
      LOG.info("Clone {}: done, {} objects", operationId, exec.createdObjects.size());
      List<String> warnings = new ArrayList<>(exec.warnings);
      warnings.addAll(SnapshotManager.notDeletedWarnings(notDeleted));
      return new CloneResult(operationId, plan, exec.report, exec.createdObjects, warnings);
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
    private final LocalIndexSequence localIndexSequence;
    private final DefinitionComparator definitionComparator;
    private final SnapshotComparator snapshotComparator;
    private final RestoreTableLock tableLock;

    private final Map<String, BackupObject> backupFullName2Object;
    private final String targetTable;
    private final String targetDataPhysical;
    private final List<String> plannedIndexes;

    private final List<String> importedSnapshots = new ArrayList<>();
    private final List<TableName> clonedHBaseTables = new ArrayList<>();
    private final Map<String, String> createdObjects = new LinkedHashMap<>();
    private final Map<String, String> hBaseTableSnapshots = new LinkedHashMap<>();
    private final List<String> warnings = new ArrayList<>();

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
      this.localIndexSequence = new LocalIndexSequence(connection);
      this.definitionComparator = new DefinitionComparator(connection, admin);
      this.snapshotComparator = new SnapshotComparator(admin, fsConf);
      this.tableLock = new RestoreTableLock(admin, operationId);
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
          if (SnapshotManager.find(admin, step.getTarget()) != null) {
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
      hBaseTableSnapshots.put(step.getTarget(), step.getSource());
      try {
        admin.cloneSnapshot(step.getSource(), table);
      } catch (TableExistsException e) {
        // remove it only if the same table already exists
        clonedHBaseTables.remove(table);
        throw new BackupException(BackupErrorCode.CONFLICT, step.getTarget(),
          "HBase table " + table + " was created by someone else during the clone",
          "choose another target name, then clone again", e);
      } catch (IOException e) {
        throw cloneSnapshotError(step, e);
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
      // Phoenix clients see the clone before it's verified. A row written then would fail the
      // verification, and the rollback would delete it
      tableLock.lockTable(table);
    }

    private void writeMetadata(ClonePlan.Step step) throws BackupException, SQLException {
      BackupObject source = backupFullName2Object.get(step.getSource());
      ObjectRef target = nameMapper.getCloneObjName(source.ref());
      List<Mutation> rows =
          CatalogRowRewriter.rewrite(CatalogRows.cellsOf(cells, source.ref()), nameMapper);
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
        parentTable = TableLookup.requireNoCache(connection, targetTable);
      }
      createdObjects.put(source.ref().getFullName(), target.getFullName());
    }

    private void createIndexIdSequence(ClonePlan.Step step) throws BackupException, SQLException {
      long maxLocalIndexId = TableLookup.requireNoCache(connection, targetTable).getIndexes()
        .stream().filter(index -> PTable.IndexType.LOCAL.equals(index.getIndexType()))
        .mapToLong(PTable::getViewIndexId).max().orElseThrow(() -> new IllegalStateException(
          "planned sequence " + step.getTarget() + ", but " + targetTable + " has no local index"));

      SequenceKey key =
        localIndexSequence.key(nameMapper.getCloneTable(), nameMapper.isNamespaceMapped());
      String name = LocalIndexSequence.nameOf(key);
      try {
        localIndexSequence.create(key, maxLocalIndexId + 1);
      } catch (SequenceAlreadyExistsException e) {
        throw new BackupException(BackupErrorCode.CONFLICT, name,
          "sequence " + name + " was created by someone else during the clone",
          "choose another target name, then clone again", e);
      }
      sequenceCreated = key;
    }

    private void verify(ClonePlan.Step step) throws BackupException, IOException, SQLException {
      // First, because an index is rebuilt from the values that Phoenix reads by the definition
      for (BackupObject object : backupFullName2Object.values()) {
        definitionComparator.compare(object.ref(), cells, nameMapper.getCloneObjName(object.ref()));
      }
      TableVerifier verifier = new TableVerifier(connection, fsConf);
      VerifyReport verifyReport =
        verifier.verifyCopy(SchemaUtil.getEscapedFullTableName(step.getTarget()));
      PTable table = TableLookup.requireNoCache(connection, step.getTarget());
      // the backup's indexes were all ACTIVE: one that is gone was dropped during the clone
      verifyReport.addRequiredIndexes(plannedIndexes);
      if (!verifyReport.passed()) {
        verifyReport.setIndexes(rebuildWrongIndexes(verifier, table, verifyReport.getIndexes()));
      }
      if (!verifyReport.passed()) {
        throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, step.getTarget(),
          "the clone doesn't match the backup: " + String.join("; ", verifyReport.errors()),
          "clone from another backup");
      }
      report = verifyReport;
      warnings.addAll(verifyReport.warnings());
      compareCells();
      warnings.forEach(w -> LOG.warn("Clone {}: {}", operationId, w));
    }

    /** Rebuilds the global indexes that don't match the table, and checks them again */
    private List<VerifyReport.IndexResult> rebuildWrongIndexes(TableVerifier verifier, PTable table,
        List<VerifyReport.IndexResult> indexResults)
        throws BackupException, IOException {
      List<VerifyReport.IndexResult> results = new ArrayList<>();
      for (VerifyReport.IndexResult indexResult : indexResults) {
        if (indexResult.passed() || indexResult.isLocal()) {
          results.add(indexResult);
          continue;
        }
        PTable index = requireIndex(table, indexResult.getIndex());
        LOG.warn("Clone {}: index {} doesn't match the table ({} missing, {} invalid, {} extra"
                + " rows). trying to rebuild them...", operationId, indexResult.getIndex(),
            indexResult.getMissing(), indexResult.getInvalid(), indexResult.getExtra());
        TableName indexTable = TableName.valueOf(index.getPhysicalName().getBytes());
        tableLock.allowWrites(indexTable);
        verifier.rebuildIndex(table, index);
        tableLock.lockTable(indexTable);
        VerifyReport.IndexResult again = verifier.verifyIndex(table, index);
        again.setRebuilt(true);
        results.add(again);
      }
      return results;
    }

    /** Compares each cloned HBase table with its snapshot, except for the rebuilt indexes */
    private void compareCells() throws BackupException, IOException {
      Set<String> rebuilt = report.getIndexes().stream().filter(VerifyReport.IndexResult::isRebuilt)
          .map(VerifyReport.IndexResult::getIndex).collect(Collectors.toSet());
      for (BackupObject object : backupFullName2Object.values()) {
        String name = nameMapper.getCloneObjName(object.ref()).getFullName();
        if (object.isLocalIndex() || rebuilt.contains(name)) {
          // A local index is in the HBase table of its table
          continue;
        }
        String table = nameMapper.getClonePhysicalName(object.getPhysicalTable());
        String snapshot = hBaseTableSnapshots.get(table);
        try {
          snapshotComparator.checkReadAccess(snapshot);
        } catch (IOException e) {
          // HBase itself has cloned the snapshot, so the user may have no access to its files
          LOG.debug("Clone {}: cannot read snapshot {}", operationId, snapshot, e);
          warnings.add("the values of " + table + " weren't compared with the backup, because the"
              + " files of its snapshot can't be read: " + e.getMessage());
          continue;
        }
        snapshotComparator.compare(table, snapshot);
      }
    }

    /** Returns the snapshots it could not delete */
    private List<String> deleteImportedSnapshots() {
      return new SnapshotManager(admin).deleteQuietly(importedSnapshots);
    }

    void rollback(BackupException failure) throws BackupException {
      List<String> notRemoved = new ArrayList<>();
      if (dropTableOnRollback && isReplaced(TableName.valueOf(targetDataPhysical))) {
        // someone dropped the clone and created another table with its name
        // or the clone was already open
        dropTableOnRollback = false;
        targetAlreadyExists = true;
      }
      if (dropTableOnRollback) {
        dropCloneTable(notRemoved);
      }
      // keep the cloned HBase tables if they may be someone else or the clone table uses them
      boolean keepHBaseTables = targetAlreadyExists || !notRemoved.isEmpty();
      if (!keepHBaseTables && isCloneNameTaken()) {
        targetAlreadyExists = true;
        keepHBaseTables = true;
      }
      deleteHBaseTables(keepHBaseTables, notRemoved);
      dropSequence(notRemoved);
      deleteImportedSnapshots().forEach(snapshot -> notRemoved.add("snapshot " + snapshot));

      if (!notRemoved.isEmpty()) {
        String nextStep = targetAlreadyExists
                          ?
                          "the clone may already be open, or someone created an object with its name. Check the"
                              + " tables left before removing them (operation " + operationId
                              + " in the log)"
                          : "remove them manually (operation " + operationId
                              + " in the log), then clone again";
        throw leftObjectsAfterRollback(failure, targetTable, notRemoved, nextStep);
      }
      LOG.info("Clone {}: rollback completed", operationId);
    }

    private void dropCloneTable(List<String> notRemoved) {
      try (Statement stmt = connection.createStatement()) {
        stmt.execute(
            "DROP TABLE IF EXISTS " + SchemaUtil.getEscapedFullTableName(targetTable) + " CASCADE");
      } catch (SQLException e) {
        // Phoenix removes the definition first. If only the rest failed, the HBase tables are
        // deleted later
        if (isInPhoenix(targetTable)) {
          LOG.warn("Clone {}: rollback cannot drop {}", operationId, targetTable, e);
          notRemoved.add("table " + targetTable);
        }
      }
    }

    /**
     * Someone may have created an object with a clone name before the clone did. Phoenix then uses
     * the cloned HBase table for it.
     */
    private boolean isCloneNameTaken() {
      List<String> taken =
          namesTakenByOthers(connection, nameMapper.backupObjName2CloneObjName().values(),
              createdObjects.values());
      if (taken.isEmpty()) {
        return false;
      }
      LOG.warn("Clone {}: {} created by someone else during the clone, the HBase tables are kept",
          operationId, taken);
      return true;
    }

    private void deleteHBaseTables(boolean keep, List<String> notRemoved) {
      for (int i = clonedHBaseTables.size() - 1; i >= 0; i--) {
        TableName table = clonedHBaseTables.get(i);
        try {
          if (!admin.tableExists(table)) {
            continue;
          }
          if (keep) {
            // it may be in use by the table of someone else
            tableLock.unlockTable(table);
            notRemoved.add("HBase table " + table);
            continue;
          }
          if (admin.isTableEnabled(table)) {
            admin.disableTable(table);
          }
          admin.deleteTable(table);
        } catch (IOException e) {
          LOG.warn("Clone {}: rollback cannot delete HBase table {}", operationId, table, e);
          notRemoved.add("HBase table " + table);
        }
      }
    }

    private void dropSequence(List<String> notRemoved) {
      if (sequenceCreated == null) {
        return;
      }
      String name = LocalIndexSequence.nameOf(sequenceCreated);
      if (isInPhoenix(targetTable)) {
        // Without the sequence, a new local index of the table would get the ID of an existing one
        LOG.info("Clone {}: {} stays, so its sequence {} is kept", operationId, targetTable, name);
        return;
      }
      try {
        // DROP TABLE may have dropped it already
        localIndexSequence.drop(sequenceCreated);
      } catch (SQLException e) {
        LOG.warn("Clone {}: rollback cannot drop sequence {}", operationId, name, e);
        notRemoved.add("sequence " + name);
      }
    }

    /** All steps are done. After this the clone may have rows of users */
    void allowWrites() throws IOException {
      tableLock.unlockTables(hBaseTableSnapshots.keySet(), targetDataPhysical);
    }

    /** The table hasn't the mark of this clone, so it can have rows of users */
    private boolean isReplaced(TableName table) {
      try {
        return admin.tableExists(table) && !tableLock.isLocked(table);
      } catch (IOException e) {
        LOG.warn("Clone {}: cannot check whose table {} is, keeping it", operationId, table, e);
        return true;
      }
    }

    private boolean isInPhoenix(String table) {
      try {
        return TableLookup.lookupNoCache(connection, table) != null;
      } catch (SQLException e) {
        LOG.warn("Clone {}: cannot check whether {} exists", operationId, table, e);
        return true;
      }
    }

    private BackupObject toCloneObject(BackupObject backupObject, ObjectRef cloneObjName) {
      BackupObject o = new BackupObject();
      o.setTenantId(cloneObjName.getTenantId());
      o.setSchema(cloneObjName.getSchema());
      o.setName(cloneObjName.getName());
      o.setType(backupObject.getType());
      o.setIndexType(backupObject.getIndexType());
      o.setPhysicalTable(backupObject.isLocalIndex()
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
        rows = CatalogRowRewriter.rewrite(CatalogRows.cellsOf(cells, obj.ref()), nameMapper);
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
        if (TableLookup.lookupNoCache(connection, name.getFullName()) != null) {
          taken.add(name.getFullName());
        }
      } catch (SQLException e) {
        LOG.warn("Cannot check whether {} exists", name.getFullName(), e);
        taken.add(name.getFullName());
      }
    }
    return taken;
  }

  private static BackupException missingIndexLink(NameMapper nameMapper, BackupObject index) {
    return new BackupException(BackupErrorCode.BACKUP_CORRUPT, index.ref().getFullName(),
      "the backup rows of " + nameMapper.getBackupTable().getFullName() + " have no link to index "
        + index.ref().getFullName(),
      "clone from another backup");
  }

  private static PTable requireIndex(PTable table, String name) {
    return table.getIndexes().stream().filter(index -> index.getName().getString().equals(name))
      .findFirst()
      .orElseThrow(() -> new IllegalStateException(table.getName() + " has no index " + name));
  }

  private static void validate(CloneRequest request) throws BackupException {
    if (StringUtils.isEmpty(request.getBackupRootDir())) {
      throw usageError("no backup root given", "give the directory the backup was written under");
    }
    if (StringUtils.isEmpty(request.getBackupId())) {
      throw usageError("no backup ID given", "give the ID of the backup to clone from");
    }
    BackupIds.validateBackupId(request.getBackupId());
  }

  static BackupException cloneSnapshotError(ClonePlan.Step step, IOException e) {
    if (e instanceof DoNotRetryIOException) {
      // HBase refused the request
      return failure(e, step);
    }
    // For example a timeout: the rollback may run before HBase has created the table
    String table = "HBase table " + step.getTarget();
    return new BackupException(BackupErrorCode.INTERNAL, step.getTarget(),
        "HBase didn't confirm the clone of a snapshot and can still create " + table + ": "
            + e.getMessage(),
        "wait a few minutes and run the clone with --dry-run. If it reports " + table
            + ", delete it in the HBase shell. Then clone again", e);
  }

  private static BackupException failure(Throwable e, ClonePlan.Step step) {
    if (e instanceof BackupException) {
      return (BackupException) e;
    }
    return new BackupException(BackupErrorCode.INTERNAL, step == null ? null : step.getTarget(),
        "clone step " + step + " failed: " + BackupException.messageOf(e),
        "see the log for the cause. clone was rolled back, try clone again", e);
  }

  private static BackupException usageError(String message, String nextStep) {
    return new BackupException(BackupErrorCode.USAGE, null, message, nextStep);
  }
}
