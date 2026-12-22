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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.schema.PTable.IndexType;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.schema.types.PLong;
import org.apache.phoenix.schema.types.PSmallint;
import org.junit.Test;

public class LocalIndexIdsTest {
  private static final short ID = -32768;
  private static final byte[] ID_BYTES = PSmallint.INSTANCE.toBytes(ID);
  private static final byte[] SMALLINT = PInteger.INSTANCE.toBytes(PSmallint.INSTANCE.getSqlType());
  private static final byte[] BIGINT = PInteger.INSTANCE.toBytes(PLong.INSTANCE.getSqlType());

  private final Set<Long> used = new HashSet<>();

  @Test
  public void testMatchingLocalIndexPasses() throws Exception {
    check(local("I1", "-32768", "SMALLINT"), IndexType.LOCAL, ID_BYTES, SMALLINT);
    assertEquals(new HashSet<>(Arrays.asList((long) ID)), used);
  }

  @Test
  public void testSequenceIdsWithOneExtraZeroBytePass() throws Exception {
    byte[] id = Arrays.copyOf(PLong.INSTANCE.toBytes(7L), PLong.INSTANCE.getByteSize() + 1);
    check(local("I1", "7", "BIGINT"), IndexType.LOCAL, id, BIGINT);
    id[id.length - 1] = 1;
    assertRefused(local("I2", "7", "BIGINT"), IndexType.LOCAL, id, BIGINT, "inconsistent");
  }

  @Test
  public void testMissingIdTypeMeansSmallint() throws Exception {
    check(local("I1", "-32768", "SMALLINT"), IndexType.LOCAL, ID_BYTES, null);
  }

  @Test
  public void testManifestThatDisagreesWithTheCatalogIsRefused() {
    assertRefused(local("I1", "-32767", "SMALLINT"), IndexType.LOCAL, ID_BYTES, SMALLINT,
      "local index ID is -32767 in manifest, but -32768 in SYSTEM.CATALOG row");
    assertRefused(local("I1", "-32768", "BIGINT"), IndexType.LOCAL, ID_BYTES, SMALLINT,
      "inconsistent");
    assertRefused(local("I1", "-32768", "SMALLINT"), IndexType.LOCAL, null, SMALLINT, "missing");
    assertRefused(local("I1", "-32768", "SMALLINT"), IndexType.GLOBAL, ID_BYTES, SMALLINT,
      "index type disagrees");
  }

  @Test
  public void testTwoIndexesWithOneIdAreRefused() throws Exception {
    check(local("I1", "-32768", "SMALLINT"), IndexType.LOCAL, ID_BYTES, SMALLINT);
    assertRefused(local("I2", "-32768", "SMALLINT"), IndexType.LOCAL, ID_BYTES, SMALLINT,
      "another local index of this table already has ID -32768");
  }

  @Test
  public void testGlobalIndexWithAnIdIsRefused() throws Exception {
    BackupObject index = object("I1", ObjectKind.INDEX, IndexType.GLOBAL);
    check(index, IndexType.GLOBAL, null, null);
    assertRefused(index, IndexType.GLOBAL, ID_BYTES, null, "unexpected local index ID");
  }

  private void assertRefused(BackupObject object, IndexType type, byte[] id, byte[] idType,
    String reason) {
    BackupException e = assertThrows(BackupException.class, () -> check(object, type, id, idType));
    assertEquals(BackupErrorCode.BACKUP_CORRUPT, e.getCode());
    assertTrue(e.getMessage(), e.getMessage().contains(reason));
  }

  private void check(BackupObject object, IndexType type, byte[] id, byte[] idType)
    throws BackupException {
    List<Cell> cells = new ArrayList<>();
    add(cells, object, PhoenixDatabaseMetaData.INDEX_TYPE,
      new byte[] { type.getSerializedValue() });
    add(cells, object, PhoenixDatabaseMetaData.VIEW_INDEX_ID, id);
    add(cells, object, PhoenixDatabaseMetaData.VIEW_INDEX_ID_DATA_TYPE, idType);
    LocalIndexIds.check(object, cells, used);
  }

  private static void add(List<Cell> cells, BackupObject object, String column, byte[] value) {
    if (value != null) {
      cells.add(
        new KeyValue(object.ref().catalogKey(), Bytes.toBytes("0"), Bytes.toBytes(column), value));
    }
  }

  private static BackupObject local(String name, String id, String idType) {
    BackupObject index = object(name, ObjectKind.INDEX, IndexType.LOCAL);
    index.setViewIndexId(id);
    index.setViewIndexIdType(idType);
    return index;
  }

  private static BackupObject object(String name, ObjectKind kind, IndexType type) {
    BackupObject object = new BackupObject();
    object.setSchema("SALES");
    object.setName(name);
    object.setType(kind);
    object.setIndexType(type.name());
    return object;
  }
}
