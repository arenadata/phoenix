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
package org.apache.phoenix.backup.journal;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileContext;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.storage.BackupIds;
import org.apache.phoenix.backup.storage.BackupLayout;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

/**
 * Saves and finds restore journals. The journal of a restore is stored inside the backup it
 * restores, at <root>/<backup ID>/journal/<operation ID>.json.
 */
public class JournalStore {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Set<String> ALLOWED_SCHEMES =
    Collections.unmodifiableSet(new HashSet<>(Arrays.asList("file", "hdfs")));

  private final FileSystem fs;
  private final Path root;

  public JournalStore(Configuration conf, Path root) throws IOException {
    this.fs = root.getFileSystem(conf);
    this.root = fs.makeQualified(new Path(root.toString()));
  }

  public Path root() {
    return root;
  }

  public Path path(String backupId, String operationId) throws BackupException {
    BackupIds.validateOperationId(operationId);
    return new BackupLayout(root, backupId).journal(operationId);
  }

  public RestoreJournal find(String operationId) throws IOException, BackupException {
    BackupIds.validateOperationId(operationId);
    Path found = null;
    try {
      for (FileStatus dir : fs.listStatus(root)) {
        String backupId = dir.getPath().getName();
        if (!dir.isDirectory() || !BackupIds.isSafeId(backupId)) {
          continue;
        }
        Path candidate = path(backupId, operationId);
        if (!fs.exists(candidate)) {
          continue;
        }
        if (found != null) {
          throw new BackupException(BackupErrorCode.CONFLICT, operationId,
            "multiple journals under " + root, "check the backup IDs for duplicate operations");
        }
        found = candidate;
      }
    } catch (FileNotFoundException e) {
      throw missingError(operationId);
    }
    if (found == null) {
      throw missingError(operationId);
    }
    try (InputStream in = fs.open(found)) {
      RestoreJournal journal = JSON.readValue(in, RestoreJournal.class);
      if (journal != null && journal.valid(operationId, found.getParent().getParent().getName())) {
        return journal;
      }
    } catch (JsonProcessingException e) {
      throw corruptError(found, e);
    }
    throw corruptError(found, null);
  }

  void requireUnused(String operationId) throws IOException, BackupException {
    try {
      find(operationId);
    } catch (BackupException e) {
      if (e.getCode() == BackupErrorCode.BACKUP_NOT_FOUND) {
        return;
      }
      throw e;
    }
    throw new BackupException(BackupErrorCode.CONFLICT, operationId, "operation ID already exists",
      "use a new operation ID");
  }

  public void checkStorage() throws BackupException {
    String scheme = root.toUri().getScheme();
    if (!ALLOWED_SCHEMES.contains(scheme)) {
      throw new BackupException(BackupErrorCode.PRECONDITION_FAILED, root.toString(),
        "restore can't keep its journal on " + scheme,
        "copy the backup to HDFS and restore it from there");
    }
  }

  void write(RestoreJournal journal, boolean create) throws IOException, BackupException {
    Path target = path(journal.getBackupId(), journal.getOperationId());
    checkStorage();
    byte[] bytes = JSON.writeValueAsBytes(journal);
    Path tmp = new Path(target.getParent(), "." + target.getName() + "." + UUID.randomUUID());
    if ("file".equals(root.toUri().getScheme())) {
      writeLocal(bytes, tmp, target, create);
    } else {
      writeHdfs(bytes, tmp, target, create);
    }
  }

  private static void writeLocal(byte[] bytes, Path tmp, Path target, boolean create)
    throws IOException {
    java.nio.file.Path source = Paths.get(tmp.toUri());
    java.nio.file.Path dest = Paths.get(target.toUri());
    Files.createDirectories(dest.getParent());
    try {
      Files.write(source, bytes, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE,
        StandardOpenOption.SYNC);
      publishLocal(source, dest, create);
      syncDirectory(dest.getParent());
      if (create) {
        syncDirectory(dest.getParent().getParent());
      }
    } finally {
      Files.deleteIfExists(source);
    }
  }

  private void writeHdfs(byte[] bytes, Path tmp, Path target, boolean create) throws IOException {
    try {
      try (FSDataOutputStream out = fs.create(tmp, false)) {
        out.write(bytes);
        out.hsync();
      }
      FileContext.getFileContext(fs.getUri(), fs.getConf()).rename(tmp, target,
        create ? Options.Rename.NONE : Options.Rename.OVERWRITE);
    } finally {
      fs.delete(tmp, false);
    }
  }

  private static void syncDirectory(java.nio.file.Path directory) throws IOException {
    try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
      channel.force(true);
    }
  }

  @VisibleForTesting
  static void publishLocal(java.nio.file.Path source, java.nio.file.Path dest, boolean create)
    throws IOException {
    if (create) {
      // hard link fails if the journal exists, while an atomic move would replace it
      Files.createLink(dest, source);
    } else {
      Files.move(source, dest, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
  }

  private BackupException missingError(String operationId) {
    return new BackupException(BackupErrorCode.BACKUP_NOT_FOUND, operationId,
      "no restore operation under " + root, "check --root and --operation");
  }

  private static BackupException corruptError(Path path, Exception cause) {
    return new BackupException(BackupErrorCode.BACKUP_CORRUPT, path.toString(),
      "invalid or incompatible restore journal", "check the journal and filesystem", cause);
  }
}
