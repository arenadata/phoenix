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
package org.apache.phoenix.backup.error;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

import java.io.IOException;
import java.util.EnumMap;
import java.util.Map;
import org.junit.Test;

public class BackupErrorCodeTest {

  @Test
  public void testExitCodes() {
    Map<BackupErrorCode, Integer> expected = new EnumMap<>(BackupErrorCode.class);
    expected.put(BackupErrorCode.USAGE, 1);
    expected.put(BackupErrorCode.UNSUPPORTED_OBJECT, 2);
    expected.put(BackupErrorCode.PRECONDITION_FAILED, 2);
    expected.put(BackupErrorCode.DDL_DURING_BACKUP, 2);
    expected.put(BackupErrorCode.CONFLICT, 3);
    expected.put(BackupErrorCode.PERMISSION_DENIED, 4);
    expected.put(BackupErrorCode.INCOMPATIBLE_VERSION, 5);
    expected.put(BackupErrorCode.BACKUP_NOT_FOUND, 6);
    expected.put(BackupErrorCode.BACKUP_CORRUPT, 6);
    expected.put(BackupErrorCode.VERIFICATION_FAILED, 7);
    expected.put(BackupErrorCode.PARTIAL, 8);
    expected.put(BackupErrorCode.INTERNAL, 9);
    // A new code must be added here, with the exit code the docs promise.
    assertEquals(expected.size(), BackupErrorCode.values().length);
    for (BackupErrorCode code : BackupErrorCode.values()) {
      assertEquals(code.name(), expected.get(code).intValue(), code.exitCode());
    }
  }

  @Test
  public void testMessageNamesCodeObjectAndNextStep() {
    BackupException e = new BackupException(BackupErrorCode.CONFLICT, "SALES_QA.ORDERS",
      "the target table already exists", "choose another name or drop the table");
    assertEquals("CONFLICT: SALES_QA.ORDERS: the target table already exists."
      + " Next: choose another name or drop the table", e.getMessage());
    assertSame(BackupErrorCode.CONFLICT, e.getCode());
    assertEquals("SALES_QA.ORDERS", e.getObjectName());
    assertEquals("choose another name or drop the table", e.getNextStep());
  }

  @Test
  public void testMessageWithoutObjectOrNextStep() {
    assertEquals("INTERNAL: snapshot failed.",
      new BackupException(BackupErrorCode.INTERNAL, null, "snapshot failed.", null).getMessage());
  }

  @Test
  public void testCauseIsKept() {
    IOException cause = new IOException("disk full");
    BackupException e =
      new BackupException(BackupErrorCode.PARTIAL, "S.T", "rollback failed", "run cleanup", cause);
    assertSame(cause, e.getCause());
    assertNull(new BackupException(BackupErrorCode.USAGE, null, "x", null).getCause());
  }
}
