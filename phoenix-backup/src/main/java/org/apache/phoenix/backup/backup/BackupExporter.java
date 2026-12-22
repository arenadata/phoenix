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

import java.io.FileNotFoundException;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsAction;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.snapshot.CorruptedSnapshotException;
import org.apache.hadoop.hbase.snapshot.ExportSnapshot;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.hadoop.hbase.snapshot.SnapshotReferenceUtil;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.util.ToolRunner;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.apache.phoenix.backup.model.StorageMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

import org.apache.hadoop.hbase.shaded.protobuf.generated.SnapshotProtos.SnapshotDescription;

/**
 * Copies snapshots out of the cluster with HBase {@link ExportSnapshot} and verifies exported
 * copies.
 * <p>
 * Exporting reads the snapshot files under the cluster's {@code hbase.rootdir}, so the
 * configuration must contain such property and the user must be able to read it.
 * <p>
 * File checksums are compared only between file systems of the same type.Other pairs, such as HDFS
 * to S3, have no comparable checksums, so ExportSnapshot would fail on copy: there only lengths are
 * compared.
 */
public class BackupExporter {

  private static final Logger LOG = LoggerFactory.getLogger(BackupExporter.class);

  private static final String CHECKSUM_COMBINE_MODE = "dfs.checksum.combine.mode";
  private static final String COMPOSITE_CRC = "COMPOSITE_CRC";
  private static final String NO_CHECKSUM_VERIFY = "-no-checksum-verify";

  private static final String NEXT_STEP_ROOT =
    "run with the cluster hbase-site.xml, which sets hbase.rootdir or use storage "
      + StorageMode.IN_CLUSTER;

  private final Configuration conf;

  public BackupExporter(Configuration conf) {
    this.conf = conf;
  }

  public void export(String snapshotName, Path dataDir) throws BackupException {
    String sourceScheme = checkSnapshotReadable(snapshotName);
    int exitCode;
    try {
      String targetScheme = dataDir.getFileSystem(conf).getUri().getScheme();
      List<String> args = exportArgs(snapshotName, dataDir, sourceScheme, targetScheme);
      if (args.contains(NO_CHECKSUM_VERIFY)) {
        LOG.info("Exporting {} from {} to {}: no comparable file checksums, comparing lengths",
          snapshotName, sourceScheme, targetScheme);
      }
      exitCode = runExportSnapshot(args);
    } catch (Exception e) {
      if (e instanceof AccessControlException) {
        throw BackupException.permissionDenied(snapshotName,
          "cannot export the snapshot to " + dataDir, e,
          "give the user write access to the backup root");
      }
      throw new BackupException(BackupErrorCode.INTERNAL, snapshotName,
        "cannot export the snapshot to " + dataDir + ": " + e.getMessage(),
        "see the log for the cause then take the backup again", e);
    }
    if (exitCode != 0) {
      throw new BackupException(
        BackupErrorCode.INTERNAL, snapshotName, "exporting the snapshot to " + dataDir
          + " failed (ExportSnapshot exit code " + exitCode + ")",
        "see the log for the cause then take the backup again");
    }
  }

  /**
   * Copies the exported snapshot into the cluster under {@code hbase.rootdir}, where it can be
   * cloned. ExportSnapshot verifies the copy before it returns.
   */
  public void importSnapshot(String snapshotName, Path dataDir, String targetName)
    throws BackupException {
    Path rootDir = null;
    int exitCode;
    try {
      rootDir = CommonFSUtils.getRootDir(conf);
      FileSystem rootFs = rootDir.getFileSystem(conf);
      rootDir = rootFs.makeQualified(rootDir);
      String sourceScheme = dataDir.getFileSystem(conf).getUri().getScheme();
      List<String> args = importArgs(snapshotName, dataDir, targetName, rootDir, sourceScheme,
        rootFs.getUri().getScheme());
      rootFs.delete(SnapshotDescriptionUtils.getWorkingSnapshotDir(targetName, rootDir, conf),
        true);
      LOG.info("Importing snapshot {} from {} to {} as {}", snapshotName, dataDir, rootDir,
        targetName);
      exitCode = runExportSnapshot(args);
    } catch (Exception e) {
      if (e instanceof AccessControlException) {
        throw BackupException.permissionDenied(snapshotName,
          "cannot import the snapshot from " + dataDir + " to " + rootDir, e,
          "run as a user that can read the backup and write hbase.rootdir");
      }
      throw new BackupException(BackupErrorCode.INTERNAL, snapshotName,
        "cannot import the snapshot from " + dataDir + ": " + e.getMessage(),
        "see the log for the cause, then try again", e);
    }
    if (exitCode != 0) {
      throw new BackupException(
        BackupErrorCode.INTERNAL, snapshotName, "importing the snapshot from " + dataDir
          + " failed (ExportSnapshot exit code " + exitCode + ")",
        "see the log for the cause, then try again");
    }
  }

  public void checkClusterAccess(FsAction action) throws BackupException {
    Path rootDir = null;
    String owner = null;
    try {
      rootDir = CommonFSUtils.getRootDir(conf);
      FileSystem rootFs = rootDir.getFileSystem(conf);
      owner = rootFs.getFileStatus(rootDir).getOwner();
      rootFs.access(rootDir, action);
    } catch (AccessControlException e) {
      throw BackupException.permissionDenied(String.valueOf(rootDir),
        "cannot " + action.name().toLowerCase() + " hbase.rootdir " + rootDir, e,
        "run as the HBase user"
          + (owner == null ? "" : " (" + owner + ", the owner of hbase.rootdir)"));
    } catch (IOException e) {
      throw new BackupException(BackupErrorCode.PRECONDITION_FAILED, String.valueOf(rootDir),
        "cannot check access to hbase.rootdir " + rootDir + ": " + e.getMessage(),
        "run with the cluster hbase-site.xml, which sets hbase.rootdir", e);
    }
  }

  @VisibleForTesting
  static List<String> exportArgs(String snapshotName, Path dataDir, String sourceScheme,
    String targetScheme) {
    List<String> args =
      new ArrayList<>(Arrays.asList("-snapshot", snapshotName, "-copy-to", dataDir.toString()));
    if (!sourceScheme.equalsIgnoreCase(targetScheme)) {
      args.add(NO_CHECKSUM_VERIFY);
    }
    return args;
  }

  @VisibleForTesting
  static List<String> importArgs(String snapshotName, Path dataDir, String targetName, Path rootDir,
    String sourceScheme, String targetScheme) {
    List<String> args = new ArrayList<>(Arrays.asList("-snapshot", snapshotName, "-target",
      targetName, "-copy-from", dataDir.toString(), "-copy-to", rootDir.toString()));
    if (!sourceScheme.equalsIgnoreCase(targetScheme)) {
      args.add(NO_CHECKSUM_VERIFY);
    }
    return args;
  }

  private int runExportSnapshot(List<String> args) throws Exception {
    Configuration exportConf = new Configuration(conf);
    exportConf.set(CHECKSUM_COMBINE_MODE, COMPOSITE_CRC);
    return ToolRunner.run(exportConf, new ExportSnapshot(), args.toArray(new String[args.size()]));
  }

  /**
   * Checks that the exported snapshot is the one the backup took: of its table, at its time, and
   * complete. Manifest can be read and each file it references exists.
   */
  public void verify(PhysicalTableEntry entry, Path dataDir) throws BackupException {
    String snapshotName = entry.getSnapshot();
    try {
      Configuration exported = new Configuration(conf);
      CommonFSUtils.setRootDir(exported, dataDir);
      CommonFSUtils.setFsDefault(exported, dataDir);
      FileSystem fs = dataDir.getFileSystem(exported);
      Path snapshotDir = SnapshotDescriptionUtils.getCompletedSnapshotDir(snapshotName, dataDir);
      SnapshotDescription desc = SnapshotDescriptionUtils.readSnapshotInfo(fs, snapshotDir);
      String taken = Instant.ofEpochMilli(desc.getCreationTime()).toString();
      if (
        !TableName.valueOf(desc.getTable()).equals(TableName.valueOf(entry.getName()))
          || !taken.equals(entry.getSnapshotTime())
      ) {
        throw new BackupException(BackupErrorCode.BACKUP_CORRUPT, snapshotName,
          "the exported snapshot " + snapshotName + " in " + dataDir + " is of " + desc.getTable()
            + " taken at " + taken + ", but the backup took it of " + entry.getName() + " at "
            + entry.getSnapshotTime(),
          "take a new backup, this one cannot be restored");
      }
      if (
        SnapshotDescriptionUtils.isExpiredSnapshot(desc.getTtl(), desc.getCreationTime(),
          System.currentTimeMillis())
      ) {
        throw SnapshotManager.expiredError(snapshotName, desc.getTtl(), desc.getCreationTime());
      }
      SnapshotReferenceUtil.verifySnapshot(exported, fs, snapshotDir, desc);
    } catch (CorruptedSnapshotException | FileNotFoundException e) {
      throw new BackupException(BackupErrorCode.BACKUP_CORRUPT, snapshotName,
        "the exported snapshot in " + dataDir + " is corrupted or incomplete: " + e.getMessage(),
        "take a new backup, this one cannot be restored", e);
    } catch (AccessControlException e) {
      throw BackupException.permissionDenied(snapshotName,
        "cannot read the exported snapshot in " + dataDir, e,
        "run as a user that can read the backup root");
    } catch (IOException e) {
      throw new BackupException(BackupErrorCode.INTERNAL, snapshotName,
        "cannot verify the exported snapshot in " + dataDir + ": " + e.getMessage(),
        "check that the backup root is reachable, then verify again", e);
    }
  }

  private String checkSnapshotReadable(String snapshotName) throws BackupException {
    Path rootDir = null;
    try {
      rootDir = CommonFSUtils.getRootDir(conf);
      FileSystem rootFs = rootDir.getFileSystem(conf);
      Path info = new Path(SnapshotDescriptionUtils.getCompletedSnapshotDir(snapshotName, rootDir),
        SnapshotDescriptionUtils.SNAPSHOTINFO_FILE);
      if (!rootFs.exists(info)) {
        throw BackupException.preconditionError(snapshotName,
          "the snapshot is not under hbase.rootdir " + rootDir, NEXT_STEP_ROOT);
      }
      return rootFs.getUri().getScheme();
    } catch (AccessControlException e) {
      throw BackupException.permissionDenied(snapshotName,
        "cannot read the cluster snapshots under hbase.rootdir " + rootDir, e,
        "run as a user that can read hbase.rootdir or use storage " + StorageMode.IN_CLUSTER);
    } catch (IOException e) {
      throw new BackupException(BackupErrorCode.PRECONDITION_FAILED, snapshotName,
        "cannot read the cluster snapshots under hbase.rootdir " + rootDir + ": " + e.getMessage(),
        NEXT_STEP_ROOT, e);
    }
  }
}
