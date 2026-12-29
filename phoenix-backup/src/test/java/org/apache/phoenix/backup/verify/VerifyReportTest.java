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
package org.apache.phoenix.backup.verify;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import org.junit.Test;

public class VerifyReportTest {

  @Test
  public void testHealthyReportPasses() {
    VerifyReport r = report(200, 200, index("SALES.ORDERS_IDX_G", 200, 0, 0));

    assertTrue(r.passed());
    assertEquals(Collections.emptyList(), r.errors());
    assertEquals(Collections.emptyList(), r.warnings());
  }

  @Test
  public void testRowCountDifferenceIsAWarningNotAFailure() {
    VerifyReport r = report(200, 199);

    assertTrue(r.passed());
    assertEquals(Collections.emptyList(), r.errors());
    assertEquals(Arrays.asList("SALES.ORDERS: Phoenix reads 200 rows but HBase holds 199. The"
      + " counts differ when rows are written during the check, or when Phoenix hides rows"
      + " expired by TTL that no compaction has removed yet"), r.warnings());
  }

  @Test
  public void testRowCountDifferenceFailsWhenEqualCountsAreRequired() {
    VerifyReport r = report(0, 500);
    r.enable(VerifyReport.Setting.REQUIRE_EQUAL_COUNTS);

    assertFalse(r.passed());
    assertEquals(Arrays.asList("SALES.ORDERS: Phoenix reads 0 rows but HBase holds 500"),
      r.errors());
    assertEquals(Collections.emptyList(), r.warnings());
  }

  @Test
  public void testEqualCountsPassWhenRequired() {
    VerifyReport r = report(200, 200);
    r.enable(VerifyReport.Setting.REQUIRE_EQUAL_COUNTS);

    assertTrue(r.passed());
  }

  @Test
  public void testSkippedIndexIsAWarningNotAFailure() {
    VerifyReport r = report(200, 200);
    r.skipIndex("SALES.ORDERS_IDX_G", "DISABLE");

    assertTrue(r.passed());
    assertEquals(Collections.singletonMap("SALES.ORDERS_IDX_G", "DISABLE"), r.getSkippedIndexes());
    assertEquals(
      Collections.singletonList("SALES.ORDERS_IDX_G is DISABLE, not ACTIVE, so it wasn't verified"),
      r.warnings());
  }

  @Test
  public void testSkippedIndexFailsWhenAllIndexesAreRequired() {
    VerifyReport r = report(200, 200);
    r.skipIndex("SALES.ORDERS_IDX_G", "DISABLE");
    r.enable(VerifyReport.Setting.REQUIRE_ALL_INDEXES);

    assertFalse(r.passed());
    assertEquals(
      Collections.singletonList("SALES.ORDERS_IDX_G is DISABLE, not ACTIVE, so it wasn't verified"),
      r.errors());
    assertEquals(Collections.emptyList(), r.warnings());
  }

  @Test
  public void testRequiredIndexThatIsGoneFails() {
    VerifyReport r = report(200, 200, index("SALES.ORDERS_IDX_G", 200, 0, 0));
    r.skipIndex("SALES.ORDERS_IDX_U", "DISABLE");
    r.addRequiredIndexes(
      Arrays.asList("SALES.ORDERS_IDX_G", "SALES.ORDERS_IDX_U", "SALES.ORDERS_IDX_L"));

    assertFalse(r.passed());
    assertEquals(Collections.singletonList("SALES.ORDERS_IDX_L is missing, so it wasn't verified"),
      r.errors());
  }

  @Test
  public void testIndexThatNobodyExpectedOnlyWarns() {
    VerifyReport r = report(200, 200, index("SALES.ORDERS_IDX_G", 200, 0, 0),
      index("SALES.ORDERS_IDX_NEW", 100, 100, 0));
    r.skipIndex("SALES.ORDERS_IDX_BUILDING", "BUILDING");
    r.addRequiredIndexes(Collections.singletonList("SALES.ORDERS_IDX_G"));
    r.enable(VerifyReport.Setting.REQUIRE_ALL_INDEXES,
      VerifyReport.Setting.ONLY_REQUIRED_INDEXES);

    assertEquals(Collections.emptyList(), r.errors());
    assertEquals(
      Arrays.asList("SALES.ORDERS_IDX_NEW: 100 missing, 0 invalid and 0 extra index rows",
        "SALES.ORDERS_IDX_BUILDING is BUILDING, not ACTIVE, so it wasn't verified"),
      r.warnings());
  }

  @Test
  public void testExpectedIndexMustBeActiveAndCorrect() {
    VerifyReport r = report(200, 200, index("SALES.ORDERS_IDX_G", 190, 10, 0));
    r.skipIndex("SALES.ORDERS_IDX_U", "DISABLE");
    r.addRequiredIndexes(
      Arrays.asList("SALES.ORDERS_IDX_G", "SALES.ORDERS_IDX_U", "SALES.ORDERS_IDX_L"));
    r.enable(VerifyReport.Setting.REQUIRE_ALL_INDEXES,
      VerifyReport.Setting.ONLY_REQUIRED_INDEXES);

    assertEquals(Arrays.asList("SALES.ORDERS_IDX_G: 10 missing, 0 invalid and 0 extra index rows",
      "SALES.ORDERS_IDX_U is DISABLE, not ACTIVE, so it wasn't verified",
      "SALES.ORDERS_IDX_L is missing, so it wasn't verified"), r.errors());
    assertEquals(Collections.emptyList(), r.warnings());
  }

  @Test
  public void testOnlyRequiredIndexesNeedsTheirNames() {
    VerifyReport r = report(200, 200, index("SALES.ORDERS_IDX_G", 190, 10, 0));

    assertThrows(IllegalStateException.class,
      () -> r.enable(VerifyReport.Setting.ONLY_REQUIRED_INDEXES));
    assertFalse(r.passed());
  }

  @Test
  public void testTableWithoutRequiredIndexes() {
    VerifyReport r = report(200, 200, index("SALES.ORDERS_IDX_NEW", 100, 100, 0));
    r.addRequiredIndexes(Collections.emptyList());
    r.enable(VerifyReport.Setting.ONLY_REQUIRED_INDEXES);

    assertTrue(r.passed());
    assertEquals(
      Collections.singletonList(
        "SALES.ORDERS_IDX_NEW: 100 missing, 0 invalid and 0 extra index rows"),
      r.warnings());
  }

  @Test
  public void testIndexProblemFailsAndNamesTheIndex() {
    VerifyReport r = report(200, 200, index("SALES.ORDERS_IDX_G", 190, 10, 0),
      index("SALES.ORDERS_IDX_U", 199, 0, 1));

    assertFalse(r.passed());
    assertEquals(Arrays.asList("SALES.ORDERS_IDX_G: 10 missing, 0 invalid and 0 extra index rows",
      "SALES.ORDERS_IDX_U: 0 missing, 1 invalid and 0 extra index rows"), r.errors());
  }

  @Test
  public void testWrongLocalIndexOfACopyOnlyWarns() {
    VerifyReport.IndexResult local = index("SALES.ORDERS_IDX_L", 190, 10, 0);
    local.setType("LOCAL");
    VerifyReport r = report(200, 200, local, index("SALES.ORDERS_IDX_G", 199, 0, 1));
    r.addRequiredIndexes(Arrays.asList("SALES.ORDERS_IDX_L", "SALES.ORDERS_IDX_G"));
    r.enable(VerifyReport.Setting.ONLY_REQUIRED_INDEXES,
      VerifyReport.Setting.ALLOW_WRONG_LOCAL_INDEXES);

    assertEquals(Collections.singletonList(
      "SALES.ORDERS_IDX_G: 0 missing, 1 invalid and 0 extra index rows"), r.errors());
    assertEquals(
      Collections.singletonList("SALES.ORDERS_IDX_L: 10 missing, 0 invalid and 0 extra index rows."
        + " Queries that use this index can return wrong results until you drop it and create it"
        + " again. Don't use ALTER INDEX ... REBUILD, Phoenix can leave a local index empty after"
        + " it"),
      r.warnings());
  }

  @Test
  public void testWrongLocalIndexFailsTheVerifyCommand() {
    VerifyReport.IndexResult local = index("SALES.ORDERS_IDX_L", 190, 10, 0);
    local.setType("LOCAL");
    VerifyReport r = report(200, 200, local);
    r.enable(VerifyReport.Setting.REQUIRE_ALL_INDEXES);

    assertEquals(Collections.singletonList(
      "SALES.ORDERS_IDX_L: 10 missing, 0 invalid and 0 extra index rows"), r.errors());
    assertEquals(Collections.emptyList(), r.warnings());
  }

  @Test
  public void testExtraIndexRowsFail() {
    VerifyReport.IndexResult extra = index("SALES.ORDERS_IDX_G", 200, 0, 0);
    extra.setExtra(3);
    VerifyReport r = report(200, 200, extra);

    assertFalse(r.passed());
    assertEquals(Arrays.asList("SALES.ORDERS_IDX_G: 0 missing, 0 invalid and 3 extra index rows"),
      r.errors());
  }

  @Test
  public void testIndexResultPassed() {
    assertTrue(index("SALES.ORDERS_IDX", 5, 0, 0).passed());
    assertFalse(index("SALES.ORDERS_IDX", 5, 1, 0).passed());
    assertFalse(index("SALES.ORDERS_IDX", 5, 0, 1).passed());

    VerifyReport.IndexResult extra = index("SALES.ORDERS_IDX", 5, 0, 0);
    extra.setExtra(1);
    assertFalse(extra.passed());
  }

  private static VerifyReport report(long phoenixRows, long hbaseRows,
    VerifyReport.IndexResult... indexes) {
    VerifyReport r = new VerifyReport();
    r.setTable("SALES.ORDERS");
    r.setPhoenixRowCount(phoenixRows);
    r.setHbaseRowCount(hbaseRows);
    r.setIndexes(new ArrayList<>(Arrays.asList(indexes)));
    return r;
  }

  private static VerifyReport.IndexResult index(String name, long valid, long missing,
    long invalid) {
    VerifyReport.IndexResult i = new VerifyReport.IndexResult();
    i.setIndex(name);
    i.setType("GLOBAL");
    i.setValid(valid);
    i.setMissing(missing);
    i.setInvalid(invalid);
    return i;
  }
}
