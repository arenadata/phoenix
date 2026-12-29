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
package org.apache.phoenix.backup.restore.planner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.fs.Path;
import org.apache.phoenix.backup.model.PhysicalTableEntry;
import org.junit.Test;

public class RestorePlanTest {

  private static final String SAVED = "{\"backupId\":\"20261211T000000Z-beef\"" + ",\"table\":\"T\""
    + ",\"clusterId\":\"C\"" + ",\"manifestChecksum\":\"E\""
    + ",\"newIndexPolicy\":\"DROP\""
    + ",\"actions\":[{\"phase\":\"SWITCH\",\"description\":\"replace T\"}]"
    + ",\"snapshots\":{\"T\":\"S\"}" + ",\"imports\":[\"T\"]" + ",\"differences\":[]"
    + ",\"conflicts\":[]" + ",\"postBackupIndexes\":[]"
    + ",\"hbaseStates\":{\"T\":{\"present\":true,\"enabled\":false,\"owners\":[\"T\"],\"descriptorParent\":null,\"regions\":[\"A\"]}}"
    + ",\"offlineTables\":[]" + ",\"localIndexSequencePresent\":true"
    + ",\"phoenixStates\":{\"T\":{\"present\":false,\"type\":null,\"parent\":null,\"physicalTable\":null,\"sequence\":null,\"lastDdlTimestamp\":null,\"catalogTimestamp\":null,\"catalogLastDdlTimestamp\":null}}"
    + ",\"steps\":[\"replace T\"]}";

  private final ObjectMapper json = new ObjectMapper();

  private RestoreRequest request() throws Exception {
    return new RestoreRequest(new Path("/tmp/backup"), "20261211T000000Z-beef", "T",
      NewIndexPolicy.DROP);
  }

  @Test
  public void preservesJournalFormatAndReadOnlyCollections() throws Exception {
    RestorePlan plan = json.treeToValue(json.readTree(SAVED), RestorePlan.class);
    assertEquals(json.readTree(SAVED), json.valueToTree(plan));
    assertEquals(Collections.singletonMap("T", "S"), plan.getSnapshots());
    assertEquals(Collections.singleton("T"), plan.getImports());
    assertThrows(UnsupportedOperationException.class, () -> plan.getActions().clear());
    assertThrows(UnsupportedOperationException.class, () -> plan.getSnapshots().clear());
    assertThrows(UnsupportedOperationException.class, () -> plan.getImports().clear());
    assertThrows(UnsupportedOperationException.class, () -> plan.getPhoenixStates().clear());
    assertThrows(UnsupportedOperationException.class,
      () -> plan.getHBaseStates().get("T").getOwners().clear());
  }

  @Test
  public void ignoresDisplayTextAndPropertyOrder() throws Exception {
    ObjectNode saved = (ObjectNode) json.readTree(SAVED);
    RestorePlan original = json.treeToValue(saved, RestorePlan.class);
    saved.set("table", saved.remove("table"));
    ObjectNode action = (ObjectNode) saved.withArray("actions").get(0);
    action.set("phase", action.remove("phase"));
    action.put("description", "Take T offline");
    saved.withArray("steps").set(0, json.getNodeFactory().textNode("Take T offline"));
    saved.withArray("differences").add("Updated explanation");
    RestorePlan reloaded = json.treeToValue(saved, RestorePlan.class);

    assertEquals(original, reloaded);
    assertEquals(original.hashCode(), reloaded.hashCode());
  }

  @Test
  public void differencesNotInEquals() throws Exception {
    RestorePlan a = new RestorePlan(request(), "C");
    RestorePlan b = new RestorePlan(request(), "C");
    a.addDifference("T: column PHONE added since backup");

    assertNotEquals(a.getDifferences(), b.getDifferences());
    assertEquals(a, b);
    assertEquals(a.hashCode(), b.hashCode());
  }

  @Test
  public void tellsWhetherItHasActionsAndConflicts() throws Exception {
    RestorePlan plan = new RestorePlan(request(), "C");
    assertFalse(plan.hasActions());
    assertFalse(plan.hasConflicts());

    plan.add(RestorePhase.VERIFY, "Verify T");
    assertTrue(plan.hasActions());
    assertFalse(plan.hasConflicts());

    plan.addConflict("T is in use");
    assertTrue(plan.hasConflicts());
  }

  @Test
  public void comparesPhasesInOrder() throws Exception {
    RestorePlan a = new RestorePlan(request(), "C");
    RestorePlan b = new RestorePlan(request(), "C");
    a.add(RestorePhase.SWITCH, "Replace T");
    a.add(RestorePhase.VERIFY, "Verify T");
    b.add(RestorePhase.VERIFY, "Verify T");
    b.add(RestorePhase.SWITCH, "Replace T");

    assertNotEquals(a, b);
  }

  @Test
  public void describesThePhasesOfARestore() throws Exception {
    assertEquals(Arrays.asList(RestorePhase.values()), phases(described(true)));
    assertEquals(Arrays.asList(RestorePhase.PREPARE, RestorePhase.SWITCH, RestorePhase.VERIFY,
      RestorePhase.RELEASE), phases(described(false)));
  }

  private RestorePlan described(boolean isTablePresent) throws Exception {
    ObjectNode saved = (ObjectNode) json.readTree(SAVED);
    saved.putArray("actions");
    saved.putArray("imports");
    saved.putObject("snapshots");
    ((ObjectNode) saved.at("/phoenixStates/T")).put("present", isTablePresent);
    RestorePlan plan = json.treeToValue(saved, RestorePlan.class);
    PhysicalTableEntry snapshot = new PhysicalTableEntry();
    snapshot.setName("T");
    snapshot.setSnapshot("S");

    RestorePlanner.describe(plan, Collections.singletonList(snapshot),
      Collections.singletonList(snapshot));
    assertEquals(Collections.singletonMap("T", "S"), plan.getSnapshots());
    assertEquals(Collections.singleton("T"), plan.getImports());
    return plan;
  }

  private static List<RestorePhase> phases(RestorePlan plan) {
    return plan.getActions().stream().map(RestoreStep::getPhase).collect(Collectors.toList());
  }

  @Test
  public void detectsChangesToInputsAndPreconditions() throws Exception {
    ObjectNode saved = (ObjectNode) json.readTree(SAVED);
    RestorePlan original = json.treeToValue(saved, RestorePlan.class);

    assertNotEquals(original,
      json.treeToValue(saved.deepCopy().put("manifestChecksum", "other"), RestorePlan.class));
    ObjectNode changed = saved.deepCopy();
    ((ObjectNode) changed.at("/phoenixStates/T")).put("sequence", 2L);
    assertNotEquals(original, json.treeToValue(changed, RestorePlan.class));

    changed = saved.deepCopy();
    ((ObjectNode) changed.at("/hbaseStates/T")).withArray("regions").add("B");
    assertNotEquals(original, json.treeToValue(changed, RestorePlan.class));

    changed = saved.deepCopy();
    changed.put("localIndexSequencePresent", false);
    assertNotEquals(original, json.treeToValue(changed, RestorePlan.class));

    changed = saved.deepCopy();
    ((ObjectNode) changed.get("snapshots")).put("T", "S2");
    assertNotEquals(original, json.treeToValue(changed, RestorePlan.class));

    changed = saved.deepCopy();
    changed.putArray("imports");
    assertNotEquals(original, json.treeToValue(changed, RestorePlan.class));

    changed = saved.deepCopy();
    changed.withArray("postBackupIndexes").add("IDX");
    assertNotEquals(original, json.treeToValue(changed, RestorePlan.class));

    changed = saved.deepCopy();
    changed.withArray("conflicts").add("target occupied");
    assertNotEquals(original, json.treeToValue(changed, RestorePlan.class));
  }

  @Test
  public void restoresTypedValuesAndDerivesDescriptionsFromActions() throws Exception {
    ObjectNode saved = (ObjectNode) json.readTree(SAVED);
    saved.put("newIndexPolicy", "FAIL");
    saved.withArray("steps").add("stale display text");
    ((ObjectNode) saved.at("/phoenixStates/T")).put("present", true).put("sequence", 7)
      .put("lastDdlTimestamp", 1234567890123L);

    RestorePlan plan = json.readValue(saved.toString(), RestorePlan.class);
    assertEquals(NewIndexPolicy.FAIL, plan.getNewIndexPolicy());
    assertEquals(Collections.singletonList("replace T"), plan.getSteps());
    assertEquals(Long.valueOf(7), plan.getPhoenixStates().get("T").getSequence());
    assertEquals(Long.valueOf(1234567890123L),
      plan.getPhoenixStates().get("T").getLastDdlTimestamp());
    assertEquals(plan, json.readValue(json.writeValueAsBytes(plan), RestorePlan.class));
  }

  @Test
  public void rejectsMissingFieldsAndUnknownPhases() throws Exception {
    ObjectNode saved = (ObjectNode) json.readTree(SAVED);
    ((ObjectNode) saved.at("/actions/0")).put("phase", "UNKNOWN");
    assertThrows(JsonMappingException.class, () -> json.treeToValue(saved, RestorePlan.class));
    for (String field : new String[] { "actions", "snapshots", "imports", "differences",
      "postBackupIndexes", "phoenixStates", "hbaseStates", "newIndexPolicy",
      "localIndexSequencePresent" }) {
      ObjectNode incomplete = (ObjectNode) json.readTree(SAVED);
      incomplete.remove(field);
      assertThrows(field, JsonMappingException.class,
        () -> json.treeToValue(incomplete, RestorePlan.class));
    }
  }
}
