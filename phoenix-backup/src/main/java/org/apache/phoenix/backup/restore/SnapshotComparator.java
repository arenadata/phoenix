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
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableSnapshotScanner;
import org.apache.hadoop.hbase.mob.MobUtils;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.hadoop.hbase.snapshot.SnapshotManifest;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.SnapshotProtos;

/**
 * Reads HBase snapshots and compares a restored table with its snapshot, cell by cell.
 */
class SnapshotComparator {

  private static final long CLOCK_SHIFT_MS = 60_000;

  private static final Comparator<Result> ROW_ORDER =
    Comparator.nullsLast(Comparator.comparing(Result::getRow, Bytes.BYTES_COMPARATOR));
  private static final Comparator<Cell> CELL_ORDER =
    Comparator.nullsLast((a, b) -> CellComparator.getInstance().compare(a, b, true));

  private final Admin admin;
  private final Configuration conf;

  SnapshotComparator(Admin admin, Configuration conf) {
    this.admin = admin;
    this.conf = conf;
  }

  private ResultScanner snapshotScanner(String snapshot) throws IOException {
    Path root = CommonFSUtils.getRootDir(conf);
    Path temp = new Path(root.getFileSystem(conf).getWorkingDirectory(), ".phoenix-restore");
    return new TableSnapshotScanner(new Configuration(conf), temp, snapshot,
      new Scan().setCacheBlocks(false));
  }

  void checkReadAccess(String snapshot) throws IOException {
    try (ResultScanner scanner = snapshotScanner(snapshot)) {
      scanner.next();
    }
  }

  /**
   * The encoded region names a table has after this snapshot is restored into its original name.
   * They contain the region creation times, so a table created by someone else never has them. The
   * region with large values (MOB) is left out, because HBase doesn't list it as a region.
   */
  Set<String> snapshotRegions(String snapshot) throws IOException {
    Path root = CommonFSUtils.getRootDir(conf);
    FileSystem fs = root.getFileSystem(conf);
    Path dir = SnapshotDescriptionUtils.getCompletedSnapshotDir(snapshot, root);
    SnapshotManifest manifest =
      SnapshotManifest.open(conf, fs, dir, SnapshotDescriptionUtils.readSnapshotInfo(fs, dir));
    Set<String> names = new TreeSet<>();
    for (SnapshotProtos.SnapshotRegionManifest region : manifest.getRegionManifests()) {
      RegionInfo info = ProtobufUtil.toRegionInfo(region.getRegionInfo());
      if (!info.isSplit() && !MobUtils.isMobRegionInfo(info)) {
        names.add(info.getEncodedName());
      }
    }
    return names;
  }

  void compare(String name, String snapshot) throws IOException, BackupException {
    TableDescriptor descriptor = admin.getDescriptor(TableName.valueOf(name));
    try (ResultScanner expected = snapshotScanner(snapshot);
      Table table = admin.getConnection().getTable(TableName.valueOf(name));
      ResultScanner actual = table.getScanner(new Scan().setCacheBlocks(false))) {
      compareRows(name, snapshot, expected.iterator(), actual.iterator(),
        cell -> isTTLExpired(descriptor, cell, System.currentTimeMillis()));
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }
  }

  static boolean isTTLExpired(TableDescriptor table, Cell cell, long now) {
    ColumnFamilyDescriptor family = table.getColumnFamily(CellUtil.cloneFamily(cell));
    if (family == null || family.getTimeToLive() == HConstants.FOREVER) {
      return false;
    }
    long ttl = family.getTimeToLive() * 1000L;
    long clockShift = Math.min(CLOCK_SHIFT_MS, ttl / 2);
    return cell.getTimestamp() + ttl <= now + clockShift;
  }

  /**
   * Compares two scans in key order. A cell found by only one of them is a difference
   */
  static void compareRows(String name, String snapshot, Iterator<Result> expected,
    Iterator<Result> actual, Predicate<Cell> expired) throws BackupException {
    long count = 0;
    Result expectedRow = nextOrNull(expected);
    Result actualRow = nextOrNull(actual);
    while (expectedRow != null || actualRow != null) {
      int order = ROW_ORDER.compare(expectedRow, actualRow);
      boolean inSnapshot = expectedRow != null && order <= 0;
      boolean inTable = actualRow != null && order >= 0;
      Cell[] expectedCells = inSnapshot ? expectedRow.rawCells() : new Cell[0];
      Cell[] actualCells = inTable ? actualRow.rawCells() : new Cell[0];
      if (!cellsMatch(expectedCells, actualCells, expired)) {
        throw new BackupException(BackupErrorCode.VERIFICATION_FAILED, name,
          "cells differ from snapshot " + snapshot + " after " + count + " rows",
          "check who could change the table, then repeat the operation");
      }
      if (inSnapshot && inTable) {
        count++;
      }
      if (inSnapshot) {
        expectedRow = nextOrNull(expected);
      }
      if (inTable) {
        actualRow = nextOrNull(actual);
      }
    }
  }

  private static boolean cellsMatch(Cell[] expectedCells, Cell[] actualCells,
    Predicate<Cell> expired) {
    Iterator<Cell> expected = Arrays.asList(expectedCells).iterator();
    Iterator<Cell> actual = Arrays.asList(actualCells).iterator();
    Cell expectedCell = nextOrNull(expected);
    Cell actualCell = nextOrNull(actual);
    while (expectedCell != null || actualCell != null) {
      int order = CELL_ORDER.compare(expectedCell, actualCell);
      boolean inSnapshot = order <= 0;
      boolean inTable = order >= 0;
      boolean inBoth = expectedCell != null && actualCell != null && order == 0;
      boolean matches = inBoth
        ? CellUtil.matchingValue(expectedCell, actualCell)
        : expired.test(inSnapshot ? expectedCell : actualCell);
      if (!matches) {
        return false;
      }
      if (inSnapshot) {
        expectedCell = nextOrNull(expected);
      }
      if (inTable) {
        actualCell = nextOrNull(actual);
      }
    }
    return true;
  }

  private static <T> T nextOrNull(Iterator<T> items) {
    return items.hasNext() ? items.next() : null;
  }
}
