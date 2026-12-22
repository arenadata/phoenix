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

import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.COLUMN_QUALIFIER_COUNTER_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_FAMILY_BYTES;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TABLE_SEQ_NUM_BYTES;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.schema.types.PLong;
import org.junit.Test;

public class PhoenixCounterUpdaterTest {

  private final ObjectRef root = ObjectRef.of(null, "S", "T");
  private final byte[] key = root.catalogKey();

  @Test
  public void bumpsEachFamilyAndIgnoresUnrelatedRows() throws Exception {
    Put saved = header(3);
    Put parent = CatalogRowRewriter.indexParentRow(ObjectRef.of(null, "S", "PARENT"), 19);
    List<Mutation> rows = Arrays.asList(saved, counter("A", 13), counter("B", 17), parent);
    List<Cell> live = Arrays.asList(get(header(7), TABLE_SEQ_NUM_BYTES),
      get(counter("A", 15), COLUMN_QUALIFIER_COUNTER_BYTES),
      get(counter("B", 12), COLUMN_QUALIFIER_COUNTER_BYTES),
      get(counter("C", 18), COLUMN_QUALIFIER_COUNTER_BYTES), get(parent, TABLE_SEQ_NUM_BYTES));
    Map<String, Long> counters = PhoenixCounterUpdater.countersOf(root, live);
    assertEquals(4, counters.size());
    List<Mutation> adjusted = new PhoenixCounterUpdater(root, counters).bumpCounters(rows);
    assertEquals(5, adjusted.size());
    assertEquals(8, version(adjusted.get(0)));
    assertEquals(19, version(adjusted.get(4)));
    assertCounter(adjusted, "A", 15);
    assertCounter(adjusted, "B", 17);
    assertCounter(adjusted, "C", 18);
    assertEquals(3, version(saved));
    assertCounter(rows, "A", 13);
    assertEquals(8, version(new PhoenixCounterUpdater(root, counters).bumpCounters(rows).get(0)));
  }

  private void assertCounter(List<Mutation> rows, String family, int expected) {
    Put wanted = counter(family, expected);
    Mutation row =
      rows.stream().filter(r -> Bytes.equals(wanted.getRow(), r.getRow())).findFirst().get();
    Cell cell = get(row, COLUMN_QUALIFIER_COUNTER_BYTES);
    assertEquals(HConstants.LATEST_TIMESTAMP, cell.getTimestamp());
    assertArrayEquals(PInteger.INSTANCE.toBytes(expected), CellUtil.cloneValue(cell));
  }

  @Test
  public void advancesSavedVersionWhenAbsentOrRecreatedWithLowerVersion() throws Exception {
    List<Mutation> rows = Collections.singletonList(header(8));
    assertEquals(9,
      version(new PhoenixCounterUpdater(root, Collections.emptyMap()).bumpCounters(rows).get(0)));
    Map<String, Long> lower = PhoenixCounterUpdater.countersOf(root,
      Collections.singletonList(get(header(2), TABLE_SEQ_NUM_BYTES)));
    assertEquals(9, version(new PhoenixCounterUpdater(root, lower).bumpCounters(rows).get(0)));
  }

  @Test
  public void rejectsOverflowAndMissingVersion() {
    assertThrows(BackupException.class,
      () -> new PhoenixCounterUpdater(root, Collections.emptyMap())
        .bumpCounters(Collections.singletonList(header(Long.MAX_VALUE))));
    assertThrows(BackupException.class,
      () -> new PhoenixCounterUpdater(root, Collections.emptyMap())
        .bumpCounters(Collections.emptyList()));
  }

  private Put header(long version) {
    return CatalogRowRewriter.indexParentRow(root, version);
  }

  private Put counter(String family, int value) {
    return new Put(Bytes.add(key, new byte[] { 0, 0 }, Bytes.toBytes(family))).addColumn(
      TABLE_FAMILY_BYTES, COLUMN_QUALIFIER_COUNTER_BYTES, PInteger.INSTANCE.toBytes(value));
  }

  private static Cell get(Mutation row, byte[] qualifier) {
    return row.get(TABLE_FAMILY_BYTES, qualifier).get(0);
  }

  private static long version(Mutation row) {
    return (Long) PLong.INSTANCE.toObject(CellUtil.cloneValue(get(row, TABLE_SEQ_NUM_BYTES)));
  }
}
