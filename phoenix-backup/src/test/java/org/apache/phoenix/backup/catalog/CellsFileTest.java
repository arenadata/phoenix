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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.junit.Test;

public class CellsFileTest {

  private static final byte[] FAMILY = Bytes.toBytes("0");

  private static List<Cell> sampleCells() {
    byte[] header = Bytes.toBytes("\u0000SALES\u0000ORDERS");
    byte[] column = Bytes.toBytes("\u0000SALES\u0000ORDERS\u0000NAME\u00000");
    return Arrays.asList(
      new KeyValue(header, FAMILY, Bytes.toBytes("TABLE_SEQ_NUM"), 1796992116496L,
        KeyValue.Type.Put, new byte[] { (byte) 0x80, 0, 0, 0, 0, 0, 0, 2 }),
      new KeyValue(header, FAMILY, Bytes.toBytes("_0"), 1796992116496L, KeyValue.Type.Put,
        new byte[0]),
      new KeyValue(column, FAMILY, Bytes.toBytes("COLUMN_QUALIFIER"), 5L, KeyValue.Type.Put,
        new byte[] { 0x00, (byte) 0xFF, 0x00, 0x0B }),
      new KeyValue(column, FAMILY, Bytes.toBytes("NOTE"), 7L, KeyValue.Type.DeleteColumn,
        new byte[0]));
  }

  @Test
  public void testRoundTripIsByteExact() throws Exception {
    List<Cell> cells = sampleCells();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    CellsFile.write(out, "SYSTEM:CATALOG", cells);
    CellsFile.Content content = CellsFile.read(new ByteArrayInputStream(out.toByteArray()));
    assertEquals("SYSTEM:CATALOG", content.sourceTable);
    assertEquals(cells.size(), content.cells.size());
    for (int i = 0; i < cells.size(); i++) {
      Cell expected = cells.get(i);
      Cell actual = content.cells.get(i);
      assertArrayEquals(CellUtil.cloneRow(expected), CellUtil.cloneRow(actual));
      assertArrayEquals(CellUtil.cloneFamily(expected), CellUtil.cloneFamily(actual));
      assertArrayEquals(CellUtil.cloneQualifier(expected), CellUtil.cloneQualifier(actual));
      assertEquals(expected.getTimestamp(), actual.getTimestamp());
      assertEquals(expected.getType(), actual.getType());
      assertArrayEquals(CellUtil.cloneValue(expected), CellUtil.cloneValue(actual));
    }
  }

  @Test
  public void testEmptyList() throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    CellsFile.write(out, "SYSTEM.CATALOG", Collections.emptyList());
    assertEquals(0, CellsFile.read(new ByteArrayInputStream(out.toByteArray())).cells.size());
  }

  @Test
  public void testReturnsSha256OfTheBytesWritten() throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    String sha = CellsFile.write(out, "SYSTEM:CATALOG", sampleCells());
    byte[] digest = MessageDigest.getInstance("SHA-256").digest(out.toByteArray());
    StringBuilder hex = new StringBuilder();
    for (byte b : digest) {
      hex.append(String.format("%02x", b));
    }
    assertEquals(hex.toString(), sha);
  }

  @Test
  public void testWrongMagicIsCorrupt() throws Exception {
    byte[] bytes = written();
    bytes[0] = 'X';
    assertCode(BackupErrorCode.BACKUP_CORRUPT, bytes);
  }

  @Test
  public void testNewerVersionIsIncompatible() throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    DataOutputStream data = new DataOutputStream(out);
    data.write(Bytes.toBytes("PHXCELLS"));
    data.writeInt(2);
    data.writeUTF("SYSTEM:CATALOG");
    data.writeInt(0);
    data.flush();
    assertCode(BackupErrorCode.INCOMPATIBLE_VERSION, out.toByteArray());
  }

  @Test
  public void testTruncatedFileIsCorrupt() throws Exception {
    byte[] bytes = written();
    assertCode(BackupErrorCode.BACKUP_CORRUPT, Arrays.copyOf(bytes, bytes.length - 3));
    assertCode(BackupErrorCode.BACKUP_CORRUPT, Arrays.copyOf(bytes, 5));
  }

  @Test
  public void testMalformedTableNameIsCorrupt() throws Exception {
    byte[] bytes = written();
    // table name byte, then magic, then version, then length
    bytes[8 + 4 + 2] = (byte) 0xFF;
    assertCode(BackupErrorCode.BACKUP_CORRUPT, bytes);
  }

  @Test
  public void testTrailingBytesAreCorrupt() throws Exception {
    byte[] bytes = written();
    assertCode(BackupErrorCode.BACKUP_CORRUPT, Arrays.copyOf(bytes, bytes.length + 1));
  }

  private static byte[] written() throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    CellsFile.write(out, "SYSTEM:CATALOG", sampleCells());
    return out.toByteArray();
  }

  private static void assertCode(BackupErrorCode expected, byte[] bytes) throws Exception {
    BackupException e = assertThrows("read a broken cells file", BackupException.class,
      () -> CellsFile.read(new ByteArrayInputStream(bytes)));
    assertEquals(e.getMessage(), expected, e.getCode());
  }
}
