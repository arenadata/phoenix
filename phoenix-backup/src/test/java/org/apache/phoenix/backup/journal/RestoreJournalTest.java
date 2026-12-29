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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.Collections;
import java.util.function.Consumer;
import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.verify.VerifyReport;
import org.junit.Test;

public class RestoreJournalTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  public void testAcceptsSavedJournals() throws Exception {
    assertTrue("not started", validAfter(j -> setProgress(j, "PENDING", "PENDING")));
    assertTrue("first step started", validAfter(j -> setProgress(j, "IN_PROGRESS", "PENDING")));
    assertTrue("second step started", validAfter(j -> setProgress(j, "DONE", "IN_PROGRESS")));
    assertTrue("failed", validAfter(j -> j.put("state", "FAILED").put("reverted", true)));
    assertTrue("complete", validAfter(j -> {
      setProgress(j, "DONE", "DONE");
      j.put("state", "COMPLETE");
    }));
  }

  @Test
  public void testRefusesMissingFields() throws Exception {
    for (String field : new String[] { "version", "operationId", "owner", "token", "root",
      "createdAt", "updatedAt", "backupId", "table", "plan", "state", "steps" }) {
      assertFalse("without " + field, validAfter(j -> j.remove(field)));
    }
    for (String field : new String[] { "phase", "progress" }) {
      assertFalse("step without " + field, validAfter(j -> step(j, 0).remove(field)));
    }
    assertFalse("null step", validAfter(j -> ((ArrayNode) j.get("steps")).setNull(0)));
    assertFalse("plan without cluster", validAfter(j -> plan(j).putNull("clusterId")));
  }

  @Test
  public void testRefusesAnotherRestore() throws Exception {
    assertFalse("version", validAfter(j -> j.put("version", RestoreJournal.VERSION + 1)));
    assertFalse("operation ID", validAfter(j -> j.put("operationId", "op-2")));
    assertFalse("backup ID", validAfter(j -> j.put("backupId", "backup-2")));
    assertFalse("copied from another backup", validAfter(j -> {
      j.put("backupId", "backup-2");
      plan(j).put("backupId", "backup-2");
    }));
    assertFalse("token", validAfter(j -> j.put("token", "../x")));
  }

  @Test
  public void testRefusesJournalThatDoesNotMatchItsPlan() throws Exception {
    assertFalse("table", validAfter(j -> j.put("table", "T2")));
    assertFalse("plan table", validAfter(j -> plan(j).put("table", "T2")));
    assertFalse("plan backup", validAfter(j -> plan(j).put("backupId", "backup-2")));
    assertFalse("no table state", validAfter(j -> plan(j).putObject("phoenixStates")));
    assertFalse("step phase", validAfter(j -> step(j, 0).put("phase", "PREPARE")));
    assertFalse("null action", validAfter(j -> ((ArrayNode) plan(j).get("actions")).setNull(0)));
    assertFalse("null table state",
      validAfter(j -> ((ObjectNode) plan(j).get("phoenixStates")).putNull("T")));
    assertFalse("missing step", validAfter(j -> ((ArrayNode) j.get("steps")).remove(1)));
    assertFalse("no steps", validAfter(j -> {
      j.putArray("steps");
      plan(j).putArray("actions");
      j.put("state", "COMPLETE");
    }));
  }

  @Test
  public void testRefusesImpossibleProgress() throws Exception {
    assertFalse("second before first", validAfter(j -> setProgress(j, "PENDING", "DONE")));
    assertFalse("two at once", validAfter(j -> setProgress(j, "IN_PROGRESS", "IN_PROGRESS")));
    assertFalse("running, all done", validAfter(j -> setProgress(j, "DONE", "DONE")));
    assertFalse("complete, step left", validAfter(j -> j.put("state", "COMPLETE")));
    assertFalse("reverted, still running", validAfter(j -> j.put("reverted", true)));
  }

  @Test
  public void testIsStartedWhenAnyStepIs() throws Exception {
    assertFalse(changed(j -> setProgress(j, "PENDING", "PENDING")).isStarted());
    assertTrue(changed(j -> setProgress(j, "IN_PROGRESS", "PENDING")).isStarted());
    assertTrue(changed(j -> setProgress(j, "DONE", "PENDING")).isStarted());
  }

  @Test
  public void testIsFinishedWhenCompleteOrReverted() throws Exception {
    assertFalse(changed(j -> j.put("state", "RUNNING")).isFinished());
    assertFalse(changed(j -> j.put("state", "FAILED")).isFinished());
    assertTrue(changed(j -> j.put("state", "FAILED").put("reverted", true)).isFinished());
    assertTrue(changed(j -> j.put("state", "COMPLETE")).isFinished());
  }

  @Test
  public void testReadsVerificationResultBack() throws Exception {
    VerifyReport.IndexResult index = new VerifyReport.IndexResult();
    index.setIndex("T_IDX");
    VerifyReport report = new VerifyReport();
    report.setTable("T");
    report.setPhoenixRowCount(5);
    report.setIndexes(Collections.singletonList(index));

    VerificationResult read =
      JSON.readValue(
        JSON.writeValueAsBytes(VerificationResult.passed(report,
          Collections.singletonList("warning"))),
        VerificationResult.class);

    assertEquals(5, read.getPhoenixRowCount());
    assertEquals("T_IDX", read.getIndexes().get(0).getIndex());
    assertEquals(Collections.singletonList("warning"), read.getWarnings());
  }

  private static boolean validAfter(Consumer<ObjectNode> change) throws IOException {
    return changed(change).valid("op-1", "backup-1");
  }

  private static RestoreJournal changed(Consumer<ObjectNode> change) throws IOException {
    ObjectNode json = JSON.valueToTree(JournalStoreTest.journal(new Path("/backups")));
    change.accept(json);
    return JSON.treeToValue(json, RestoreJournal.class);
  }

  private static ObjectNode plan(ObjectNode journal) {
    return (ObjectNode) journal.get("plan");
  }

  private static ObjectNode step(ObjectNode journal, int index) {
    return (ObjectNode) journal.get("steps").get(index);
  }

  private static void setProgress(ObjectNode journal, String first, String second) {
    step(journal, 0).put("progress", first);
    step(journal, 1).put("progress", second);
  }
}
