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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.junit.Test;

public class SnapshotComparatorTest {

  private static final long EXPIRED = 10;
  private static final long KEPT = 100;

  private static Cell cell(String row, String column, long time, String value) {
    return new KeyValue(Bytes.toBytes(row), Bytes.toBytes("0"), Bytes.toBytes(column), time,
      Bytes.toBytes(value));
  }

  private static Result row(Cell... cells) {
    return Result.create(cells);
  }

  private static void compare(List<Result> saved, List<Result> live) throws BackupException {
    SnapshotComparator.compareRows("T", "S", saved.iterator(), live.iterator(),
      cell -> cell.getTimestamp() == EXPIRED);
  }

  private static void assertDiffers(List<Result> saved, List<Result> live) {
    assertEquals(BackupErrorCode.VERIFICATION_FAILED,
      assertThrows(BackupException.class, () -> compare(saved, live)).getCode());
  }

  @Test
  public void testEqualRowsMatchAndRealDifferencesFail() throws Exception {
    Result a = row(cell("a", "x", KEPT, "1"));
    Result b = row(cell("b", "x", KEPT, "1"));
    compare(Arrays.asList(a, b), Arrays.asList(a, b));
    assertDiffers(Arrays.asList(a, b), Arrays.asList(a));
    assertDiffers(Arrays.asList(b), Arrays.asList(a, b));
    assertDiffers(Arrays.asList(a), Arrays.asList(b));
    assertDiffers(Arrays.asList(a), Arrays.asList(row(cell("a", "x", KEPT, "2"))));
    assertDiffers(Arrays.asList(a),
      Arrays.asList(row(cell("a", "x", KEPT, "1"), cell("a", "y", KEPT, "1"))));
  }

  @Test
  public void testInternalSequenceIdsDoNotMatter() throws Exception {
    // HFiles keep them, an ordinary scan returns 0
    KeyValue saved = (KeyValue) cell("a", "x", KEPT, "1");
    saved.setSequenceId(7);
    compare(Arrays.asList(row(saved)), Arrays.asList(row(cell("a", "x", KEPT, "1"))));
  }

  @Test
  public void testCellsThatExpireBetweenTheScansAreNotADifference() throws Exception {
    Cell kept = cell("b", "x", KEPT, "1");
    Result expiring = row(cell("a", "x", EXPIRED, "1"));
    compare(Arrays.asList(expiring, row(kept)), Arrays.asList(row(kept)));
    compare(Arrays.asList(row(kept)), Arrays.asList(expiring, row(kept)));
    compare(Arrays.asList(row(kept, cell("b", "y", EXPIRED, "1"))), Arrays.asList(row(kept)));
  }

  @Test
  public void testOnlyCellsOlderThanTheFamilyTtlExpire() {
    TableDescriptor table = TableDescriptorBuilder.newBuilder(TableName.valueOf("T"))
      .setColumnFamily(
        ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes("0")).setTimeToLive(3600).build())
      .build();
    long now = 100_000_000L;
    assertTrue(SnapshotComparator.isTTLExpired(table, cell("a", "x", now - 3_600_000, ""), now));
    assertFalse(SnapshotComparator.isTTLExpired(table, cell("a", "x", now - 3_000_000, ""), now));
    // The clock tolerance is a minute, but with a short TTL it must not cover fresh cells
    TableDescriptor minute = TableDescriptorBuilder.newBuilder(TableName.valueOf("T"))
      .setColumnFamily(
        ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes("0")).setTimeToLive(60).build())
      .build();
    assertFalse(SnapshotComparator.isTTLExpired(minute, cell("a", "x", now - 10_000, ""), now));
    assertTrue(SnapshotComparator.isTTLExpired(minute, cell("a", "x", now - 45_000, ""), now));
    TableDescriptor forever = TableDescriptorBuilder.newBuilder(TableName.valueOf("T"))
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of("0")).build();
    assertFalse(SnapshotComparator.isTTLExpired(forever, cell("a", "x", 1, ""), now));
  }
}
