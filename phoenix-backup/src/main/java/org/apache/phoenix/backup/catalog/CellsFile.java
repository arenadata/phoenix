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
package org.apache.phoenix.backup.catalog;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UTFDataFormatException;
import java.security.DigestInputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellBuilderType;
import org.apache.hadoop.hbase.ExtendedCellBuilder;
import org.apache.hadoop.hbase.ExtendedCellBuilderFactory;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.MetadataFileEntry;
import org.apache.phoenix.backup.storage.BackupLayout;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.CellProtos;

/**
 * The backup's copy of SYSTEM.CATALOG cells. Structure:
 * <ol>
 * <li>8 bytes: the magic "PHXCELLS"</li>
 * <li>int32: the format version (1)</li>
 * <li>UTF: the catalog table the cells came from, e.g. "SYSTEM:CATALOG"</li>
 * <li>int32: the cell count</li>
 * <li>count x: int32 length, then that many bytes of an HBase CellProtos.Cell message</li>
 * </ol>
 */
public class CellsFile {

  public static final int VERSION = 1;

  private static final byte[] MAGIC = Bytes.toBytes("PHXCELLS");
  private static final int MAX_CELL_BYTES = 64 << 20;

  public static final class Content {
    public final String sourceTable;
    public final List<Cell> cells;

    Content(String sourceTable, List<Cell> cells) {
      this.sourceTable = sourceTable;
      this.cells = Collections.unmodifiableList(cells);
    }
  }

  private CellsFile() {
  }

  public static String write(OutputStream out, String sourceTable, List<Cell> cells)
    throws IOException {
    MessageDigest sha = sha256();
    // Not closed, caller must close it
    DataOutputStream data = new DataOutputStream(new DigestOutputStream(out, sha));
    data.write(MAGIC);
    data.writeInt(VERSION);
    data.writeUTF(sourceTable);
    data.writeInt(cells.size());
    for (Cell cell : cells) {
      byte[] message = ProtobufUtil.toCell(cell, false).toByteArray();
      data.writeInt(message.length);
      data.write(message);
    }
    data.flush();
    return Bytes.toHex(sha.digest());
  }

  /** Reads the backup cells file and checks it against the manifest: its SHA-256 and cell count */
  public static List<Cell> readChecked(FileSystem fs, BackupLayout layout, Manifest manifest,
    String nextStep) throws IOException, BackupException {
    String cellsPath = layout.metadataDir().getName() + "/" + layout.catalogCells().getName();
    MetadataFileEntry entry =
      manifest.getMetadataFiles() == null ? null : manifest.getMetadataFiles().get(cellsPath);
    if (entry == null) {
      throw corruptError(manifest, "the manifest lists no " + cellsPath, nextStep, null);
    }
    MessageDigest sha = sha256();
    Content content;
    try (InputStream in = new DigestInputStream(fs.open(layout.catalogCells()), sha)) {
      content = read(in);
    } catch (FileNotFoundException e) {
      throw corruptError(manifest, cellsPath + " is missing", nextStep, e);
    }
    String sha256 = Bytes.toHex(sha.digest());
    if (!sha256.equals(entry.getSha256()) || content.cells.size() != entry.getCells()) {
      throw corruptError(manifest,
        cellsPath + " doesn't match the manifest: SHA-256 " + sha256 + ", " + content.cells.size()
          + " cells, but expected " + entry.getSha256() + ", " + entry.getCells(),
        nextStep, null);
    }
    return content.cells;
  }

  private static BackupException corruptError(Manifest m, String message, String nextStep,
    Throwable cause) {
    return new BackupException(BackupErrorCode.BACKUP_CORRUPT, m.getBackupId(),
      "backup " + m.getBackupId() + ": " + message, nextStep, cause);
  }

  public static Content read(InputStream in) throws IOException, BackupException {
    DataInputStream data = new DataInputStream(in);
    try {
      byte[] magic = new byte[MAGIC.length];
      data.readFully(magic);
      if (!Arrays.equals(magic, MAGIC)) {
        throw corruptError("Incorrect cells file. Magic header doesn't match!");
      }
      int version = data.readInt();
      if (version != VERSION) {
        throw new BackupException(BackupErrorCode.INCOMPATIBLE_VERSION, null,
          "cells file format version=" + version + ". tool supports version=" + VERSION, null);
      }
      String sourceTable = data.readUTF();
      int count = data.readInt();
      if (count < 0) {
        throw corruptError("negative cell count " + count);
      }
      List<Cell> cells = new ArrayList<>(Math.min(count, 1 << 16));
      ExtendedCellBuilder builder = ExtendedCellBuilderFactory.create(CellBuilderType.DEEP_COPY);
      for (int i = 0; i < count; i++) {
        int length = data.readInt();
        if (length < 0 || length > MAX_CELL_BYTES) {
          throw corruptError("cell " + i + " has incorrect length " + length);
        }
        byte[] message = new byte[length];
        data.readFully(message);
        cells.add(ProtobufUtil.toCell(builder, parse(message, i), false));
      }
      if (data.read() != -1) {
        throw corruptError("unexpected bytes after the last of " + count + " cells");
      }
      return new Content(sourceTable, cells);
    } catch (EOFException e) {
      throw corruptError("premature end of the file", e);
    } catch (UTFDataFormatException e) {
      throw corruptError("the source table name is malformed", e);
    }
  }

  private static CellProtos.Cell parse(byte[] message, int index) throws BackupException {
    try {
      return CellProtos.Cell.parseFrom(message);
    } catch (IOException e) {
      throw corruptError("cell " + index + " is corrupted", e);
    }
  }

  private static BackupException corruptError(String message) {
    return corruptError(message, null);
  }

  private static BackupException corruptError(String message, Throwable cause) {
    return new BackupException(BackupErrorCode.BACKUP_CORRUPT, null, message,
      "the backup's catalog file is corrupted", cause);
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }
}
