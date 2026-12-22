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
package org.apache.phoenix.backup.storage;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.junit.Test;

public class BackupIdsTest {

  private static final DateTimeFormatter ID_TIME =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'");

  @Test
  public void testBackupIdFormat() {
    String id = BackupIds.newBackupId();
    assertTrue(id, id.matches("\\d{8}T\\d{6}Z-[0-9a-f]{4}"));
  }

  @Test
  public void testBackupIdTimeIsCurrentUtcTime() {
    Instant before = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    String id = BackupIds.newBackupId();
    Instant after = Instant.now();
    Instant inId = LocalDateTime.parse(id.substring(0, 16), ID_TIME).toInstant(ZoneOffset.UTC);

    assertTrue(id + " is not between " + before + " and " + after,
      !inId.isBefore(before) && !inId.isAfter(after));
  }

  @Test
  public void testOperationIdFormat() {
    String id = BackupIds.newOperationId();
    assertTrue(id, id.matches("op-\\d{8}T\\d{6}Z-[0-9a-f]{4}"));
  }

  @Test
  public void testSnapshotName() {
    assertEquals("phx_bkp_20261210T153012Z-7f3a_SALES_ORDERS",
      BackupIds.snapshotName("20261210T153012Z-7f3a", "SALES:ORDERS", new HashSet<>()));
    assertEquals("phx_bkp_20261210T153012Z-7f3a_SALES.ORDERS",
      BackupIds.snapshotName("20261210T153012Z-7f3a", "SALES.ORDERS", new HashSet<>()));
  }

  @Test
  public void testRestoresWithTheSameOperationIdHaveOtherNames() {
    String operation = "op-20261217T101500Z-0b1c";
    assertEquals("safety-op-20261217T101500Z-0b1c-6f1d2c3b", BackupIds.safetyBackupId(
      BackupIds.uniqueOperationId(operation, "6f1d2c3b-8a4e-4c1f-9d57-0e2b7a6c5d41")));
    assertNotEquals(BackupIds.uniqueOperationId(operation, UUID.randomUUID().toString()),
      BackupIds.uniqueOperationId(operation, UUID.randomUUID().toString()));
  }

  @Test
  public void testImportedSnapshotNameIsUniqueToTheClone() {
    assertEquals("phx_bkp_20261210T153012Z-7f3a_SALES.ORDERS_op-20261217T101500Z-0b1c",
      BackupIds.importedSnapshotName("phx_bkp_20261210T153012Z-7f3a_SALES.ORDERS",
        "op-20261217T101500Z-0b1c"));
  }

  @Test
  public void testSnapshotNameCollision() {
    Set<String> used = new HashSet<>(Collections.singleton("phx_bkp_X_A_B_C"));

    assertEquals("phx_bkp_X_A_B_C_2", BackupIds.snapshotName("X", "A:B_C", used));
    assertEquals("phx_bkp_X_A_B_C_3", BackupIds.snapshotName("X", "A_B:C", used));
    assertEquals(
      new HashSet<>(Arrays.asList("phx_bkp_X_A_B_C", "phx_bkp_X_A_B_C_2", "phx_bkp_X_A_B_C_3")),
      used);
  }

  @Test
  public void testAcceptsGeneratedIds() throws Exception {
    BackupIds.validateBackupId(BackupIds.newBackupId());
    BackupIds.validateOperationId(BackupIds.newOperationId());
  }

  @Test
  public void testRejectsIdsThatEscapeTheRoot() {
    for (String id : new String[] { null, "", ".", "..", "a/b", "../x", "a b" }) {
      BackupException backup =
        assertThrows(id, BackupException.class, () -> BackupIds.validateBackupId(id));
      assertEquals(BackupErrorCode.USAGE, backup.getCode());
      assertEquals(id, backup.getObjectName());

      BackupException operation =
        assertThrows(id, BackupException.class, () -> BackupIds.validateOperationId(id));
      assertEquals(BackupErrorCode.USAGE, operation.getCode());
      assertEquals(id, operation.getObjectName());
    }
  }
}
