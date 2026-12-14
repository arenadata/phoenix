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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.ObjectRef;
import org.junit.Test;

public class NameMapperTest {

  private static final ObjectRef TABLE = ObjectRef.of(null, "SALES", "ORDERS");
  private static final ObjectRef IDX_G = ObjectRef.of(null, "SALES", "ORDERS_IDX_G");
  private static final ObjectRef IDX_L = ObjectRef.of(null, "SALES", "ORDERS_IDX_L");

  @Test
  public void testTableAndIndexNames() throws Exception {
    NameMapper nameMapper =
      build(false, "SALES.ORDERS", "SALES_NEW.ORDERS", Collections.emptyMap());
    assertEquals(ObjectRef.of(null, "SALES_NEW", "ORDERS"), nameMapper.getCloneObjName(TABLE));
    assertEquals(ObjectRef.of(null, "SALES_NEW", "ORDERS_ORDERS_IDX_G"),
      nameMapper.getCloneObjName(IDX_G));
    assertEquals(ObjectRef.of(null, "SALES_NEW", "ORDERS_ORDERS_IDX_L"),
      nameMapper.getCloneObjName(IDX_L));
    // the table first, then its indexes in manifest order
    assertEquals(Arrays.asList(TABLE, IDX_G, IDX_L),
      new ArrayList<>(nameMapper.backupObjName2CloneObjName().keySet()));
  }

  @Test
  public void testPhysicalNames() throws Exception {
    NameMapper nameMapper =
      build(false, "SALES.ORDERS", "SALES_NEW.ORDERS", Collections.emptyMap());
    assertEquals("SALES_NEW.ORDERS", nameMapper.getClonePhysicalName("SALES.ORDERS"));
    assertEquals("SALES_NEW.ORDERS_ORDERS_IDX_G",
      nameMapper.getClonePhysicalName("SALES.ORDERS_IDX_G"));
  }

  @Test
  public void testNamespaceMappedPhysicalNames() throws Exception {
    NameMapper nameMapper = build(true, "SALES.ORDERS", "SALES_NEW.ORDERS", Collections.emptyMap());
    assertEquals("SALES_NEW:ORDERS", nameMapper.getClonePhysicalName("SALES:ORDERS"));
    assertEquals("SALES_NEW:ORDERS_ORDERS_IDX_G",
      nameMapper.getClonePhysicalName("SALES:ORDERS_IDX_G"));
  }

  @Test
  public void testLocalIndexSharesTheTablePhysicalName() throws Exception {
    Manifest m = manifest(false);
    NameMapper nameMapper =
      NameMapper.build(m, "SALES.ORDERS", "SALES_NEW.ORDERS", Collections.emptyMap(), false);
    String localIndexPhysical = object(m, IDX_L).getPhysicalTable();
    assertEquals("SALES_NEW.ORDERS", nameMapper.getClonePhysicalName(localIndexPhysical));
  }

  @Test
  public void testNamesWithoutSchema() throws Exception {
    NameMapper nameMapper =
      build(false, "SALES.ORDERS", "SALES_NEW.ORDERS_COPY", Collections.emptyMap());
    assertEquals("ORDERS_COPY", nameMapper.getCloneName("ORDERS"));
    assertEquals("ORDERS_COPY_ORDERS_IDX_G", nameMapper.getCloneName("ORDERS_IDX_G"));
  }

  @Test
  public void testNamesAreNormalized() throws Exception {
    Map<String, String> overrides = new HashMap<>();
    overrides.put("sales.orders_idx_g", "sales_new.oig");
    NameMapper nameMapper = build(false, "sales.orders", "sales_new.orders", overrides);
    assertEquals(ObjectRef.of(null, "SALES_NEW", "ORDERS"), nameMapper.getCloneObjName(TABLE));
    assertEquals(ObjectRef.of(null, "SALES_NEW", "OIG"), nameMapper.getCloneObjName(IDX_G));
  }

  @Test
  public void testOverrideUsed() throws Exception {
    NameMapper nameMapper = build(false, "SALES.ORDERS", "SALES_NEW.ORDERS",
      Collections.singletonMap("SALES.ORDERS_IDX_G", "SALES_NEW.OIG"));
    assertEquals(ObjectRef.of(null, "SALES_NEW", "OIG"), nameMapper.getCloneObjName(IDX_G));
    assertEquals("SALES_NEW.OIG", nameMapper.getClonePhysicalName("SALES.ORDERS_IDX_G"));
    // the other index keeps the default name
    assertEquals(ObjectRef.of(null, "SALES_NEW", "ORDERS_ORDERS_IDX_L"),
      nameMapper.getCloneObjName(IDX_L));
  }

  @Test
  public void testOverrideOfUnknownIndexRejected() {
    assertUsage("SALES.ORDERS_IDX_X", "SALES.ORDERS", "SALES_NEW.ORDERS",
      Collections.singletonMap("SALES.ORDERS_IDX_X", "SALES_NEW.X"));
  }

  @Test
  public void testOverrideOfTheTableRejected() {
    assertUsage("SALES.ORDERS", "SALES.ORDERS", "SALES_NEW.ORDERS",
      Collections.singletonMap("SALES.ORDERS", "SALES_NEW.X"));
  }

  @Test
  public void testOverrideIntoAnotherSchemaRejected() {
    assertUsage("OTHER.OIG", "SALES.ORDERS", "SALES_NEW.ORDERS",
      Collections.singletonMap("SALES.ORDERS_IDX_G", "OTHER.OIG"));
  }

  @Test
  public void testIllegalTargetNameRejected() {
    assertUsage("SALES_NEW.BAD NAME", "SALES.ORDERS", "SALES_NEW.BAD NAME", Collections.emptyMap());
  }

  @Test
  public void testTwoObjectsWithOneTargetRejected() {
    assertUsage("SALES_NEW.ORDERS", "SALES.ORDERS", "SALES_NEW.ORDERS",
      Collections.singletonMap("SALES.ORDERS_IDX_G", "SALES_NEW.ORDERS"));
  }

  @Test
  public void testTableNotInBackupRejected() {
    assertUsage("SALES.MISSING", "SALES.MISSING", "SALES_NEW.ORDERS", Collections.emptyMap());
  }

  @Test
  public void testIndexIsNotASourceTable() {
    assertUsage("SALES.ORDERS_IDX_G", "SALES.ORDERS_IDX_G", "SALES_NEW.X", Collections.emptyMap());
  }

  @Test(expected = IllegalArgumentException.class)
  public void testUnmappedObjectRejected() throws Exception {
    build(false, "SALES.ORDERS", "SALES_NEW.ORDERS", Collections.emptyMap())
      .getCloneObjName(ObjectRef.of(null, "SALES", "OTHER"));
  }

  @Test
  public void testQuotedNameWithDotIsRejected() {
    // Phoenix would read "A.B" as schema A and table B
    assertUsage("\"SALES.NEW\".ORDERS", "SALES.ORDERS", "\"SALES.NEW\".ORDERS",
      Collections.emptyMap());
    assertUsage("\"SALES.ORDERS\"", "\"SALES.ORDERS\"", "SALES_NEW.ORDERS", Collections.emptyMap());
    assertUsage("SALES_NEW.\"IDX.G\"", "SALES.ORDERS", "SALES_NEW.ORDERS",
      Collections.singletonMap("SALES.ORDERS_IDX_G", "SALES_NEW.\"IDX.G\""));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testUnmappedPhysicalNameRejected() throws Exception {
    build(false, "SALES.ORDERS", "SALES_NEW.ORDERS", Collections.emptyMap())
      .getClonePhysicalName("SALES.OTHER");
  }

  private static void assertUsage(String objectName, String source, String target,
    Map<String, String> overrides) {
    BackupException e =
      assertThrows("mapping " + source + " to " + target + " with " + overrides + " was accepted",
        BackupException.class, () -> build(false, source, target, overrides));
    assertEquals(e.getMessage(), BackupErrorCode.USAGE, e.getCode());
    assertEquals(e.getMessage(), objectName, e.getObjectName());
    assertTrue(e.getMessage(), e.getNextStep() != null && !e.getNextStep().isEmpty());
  }

  private static NameMapper build(boolean namespaceMapped, String source, String target,
    Map<String, String> overrides) throws BackupException {
    return NameMapper.build(manifest(namespaceMapped), source, target, overrides, namespaceMapped);
  }

  static Manifest manifest(boolean namespaceMapped) {
    String separator = namespaceMapped ? ":" : ".";
    List<BackupObject> objects = new ArrayList<>();
    objects.add(object(1, ObjectKind.TABLE, "ORDERS", null, null, "SALES" + separator + "ORDERS"));
    objects.add(object(2, ObjectKind.INDEX, "ORDERS_IDX_G", "GLOBAL", 1,
      "SALES" + separator + "ORDERS_IDX_G"));
    objects
      .add(object(3, ObjectKind.INDEX, "ORDERS_IDX_L", "LOCAL", 1, "SALES" + separator + "ORDERS"));
    objects.add(object(4, ObjectKind.TABLE, "OTHER", null, null, "SALES" + separator + "OTHER"));

    Manifest m = new Manifest();
    m.setBackupId("20261214T000000Z");
    m.setObjects(objects);
    return m;
  }

  private static BackupObject object(int id, ObjectKind kind, String name, String indexType,
    Integer parentId, String physical) {
    BackupObject o = new BackupObject();
    o.setId(id);
    o.setSchema("SALES");
    o.setName(name);
    o.setType(kind);
    o.setIndexType(indexType);
    o.setParentId(parentId);
    o.setPhysicalTable(physical);
    return o;
  }

  private static BackupObject object(Manifest manifest, ObjectRef ref) {
    for (BackupObject o : manifest.getObjects()) {
      if (o.ref().equals(ref)) {
        return o;
      }
    }
    throw new AssertionError(ref + " not in the manifest");
  }
}
