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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.UUID;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.AccessControlException;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;

public class ManifestIO {

  public static final int CURRENT_FORMAT_VERSION = 1;

  private static final ObjectMapper MAPPER =
    new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
      .enable(SerializationFeature.INDENT_OUTPUT);

  private ManifestIO() {
  }

  public static void write(FileSystem fs, Path path, Manifest manifest) throws IOException {
    if (fs.exists(path)) {
      throw new FileAlreadyExistsException("manifest already exists: " + path);
    }
    Path tmp = new Path(path.getParent(), "." + path.getName() + ".tmp-" + UUID.randomUUID());
    try {
      try (OutputStream out = fs.create(tmp, false)) {
        MAPPER.writeValue(out, manifest);
      }
      if (!fs.rename(tmp, path)) {
        throw new IOException("could not rename " + tmp + " to " + path);
      }
    } finally {
      if (fs.exists(tmp)) {
        fs.delete(tmp, false);
      }
    }
  }

  public static Manifest read(FileSystem fs, Path path) throws BackupException {
    Manifest manifest;
    try (InputStream in = fs.open(path)) {
      manifest = MAPPER.readValue(in, Manifest.class);
    } catch (FileNotFoundException e) {
      throw new BackupException(BackupErrorCode.BACKUP_NOT_FOUND, path.toString(),
        "backup manifest is not found",
        "check the backup root and ID. 'list' shows the backups in root dir", e);
    } catch (AccessControlException e) {
      throw BackupException.permissionDenied(path.toString(), "cannot read manifest", e,
        "run as a user who can read the backup root");
    } catch (JsonProcessingException e) {
      throw corrupt(path, "the manifest is not valid manifest JSON: " + e.getOriginalMessage(), e);
    } catch (IOException e) {
      throw new BackupException(BackupErrorCode.INTERNAL, path.toString(),
        "cannot read the manifest: " + e.getMessage(), "check the file system and retry", e);
    }
    if (manifest == null) {
      throw corrupt(path, "manifest is empty", null);
    }
    if (manifest.getFormatVersion() <= 0) {
      throw corrupt(path, "manifest has no formatVersion", null);
    }
    if (manifest.getFormatVersion() != CURRENT_FORMAT_VERSION) {
      throw new BackupException(
        BackupErrorCode.INCOMPATIBLE_VERSION, path.toString(), "backup format version="
          + manifest.getFormatVersion() + " tool reads version=" + CURRENT_FORMAT_VERSION,
        "use the phoenix-backup version that created the backup");
    }
    String missing = missingPart(manifest);
    if (missing != null) {
      throw corrupt(path, "the manifest " + missing, null);
    }
    return manifest;
  }

  private static String missingPart(Manifest manifest) {
    if (manifest.getSource() == null || manifest.getSource().getCatalogVersion() <= 0) {
      return "has no source catalog version";
    }
    if (manifest.getObjects() == null || manifest.getObjects().isEmpty()) {
      return "lists no objects";
    }
    for (BackupObject obj : manifest.getObjects()) {
      if (obj == null || obj.getName() == null || obj.getType() == null) {
        return "has an object without name or type";
      }
    }
    if (manifest.getPhysicalTables() == null || manifest.getPhysicalTables().isEmpty()) {
      return "lists no physical tables";
    }
    for (PhysicalTableEntry entry : manifest.getPhysicalTables()) {
      if (entry == null || entry.getName() == null || entry.getSnapshot() == null) {
        return "has a physical table without name or snapshot";
      }
    }
    return null;
  }

  private static BackupException corrupt(Path path, String message, Throwable cause) {
    return new BackupException(BackupErrorCode.BACKUP_CORRUPT, path.toString(), message,
      "the backup cannot be used", cause);
  }
}
