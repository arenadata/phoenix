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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.EnumSet;
import org.apache.hadoop.hbase.NamespaceNotFoundException;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupOptions;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.SourceInfo;
import org.apache.phoenix.backup.model.StorageMode;
import org.junit.Test;

public class BackupCompatibilityTest {

  @Test
  public void testCloneIntoMissingNamespaceIsRefused() throws Exception {
    Admin admin = mock(Admin.class);
    when(admin.getNamespaceDescriptor("SALES_NEW"))
      .thenThrow(new NamespaceNotFoundException("SALES_NEW"));
    BackupException e = assertThrows(BackupException.class, () -> BackupCompatibility
      .checkNamespacesExist(admin, Arrays.asList("SALES_NEW:ORDERS", "SALES_NEW:ORDERS_IDX")));
    assertEquals(BackupErrorCode.PRECONDITION_FAILED, e.getCode());
    assertEquals("SALES_NEW", e.getObjectName());
    assertTrue(e.getMessage(), e.getMessage().contains("CREATE SCHEMA \"SALES_NEW\""));
  }

  @Test
  public void testEachNamespaceIsCheckedOnceAndTheDefaultOneNever() throws Exception {
    Admin admin = mock(Admin.class);
    BackupCompatibility.checkNamespacesExist(admin,
      Arrays.asList("SALES_NEW:ORDERS", "SALES_NEW:ORDERS_IDX", "SALES.ORDERS"));
    verify(admin, times(1)).getNamespaceDescriptor("SALES_NEW");
    verify(admin, never()).getNamespaceDescriptor("default");
  }

  private static final long CLUSTER = 1_700_000_000_000L;

  @Test
  public void testBackupFromOlderOrSameCatalogVersionIsAccepted() throws Exception {
    BackupCompatibility.check(manifest(CLUSTER - 1, false), CLUSTER, false);
    BackupCompatibility.check(manifest(CLUSTER, true), CLUSTER, true);
  }

  @Test
  public void testBackupFromNewerCatalogVersionIsRefused() {
    assertRefused(BackupErrorCode.INCOMPATIBLE_VERSION, manifest(CLUSTER + 1, false), false);
  }

  @Test
  public void testBackupWithOtherNamespaceMappingIsRefused() {
    BackupException e =
      assertRefused(BackupErrorCode.INCOMPATIBLE_VERSION, manifest(CLUSTER, true), false);
    assertTrue(e.getMessage(),
      e.getMessage().contains("taken with namespace mapping on, this cluster has it off"));
    assertRefused(BackupErrorCode.INCOMPATIBLE_VERSION, manifest(CLUSTER, false), true);
  }

  @Test
  public void testManifestWithoutSourceOrStorageModeIsCorrupt() {
    Manifest noSource = manifest(CLUSTER, false);
    noSource.setSource(null);
    Manifest noOptions = manifest(CLUSTER, false);
    noOptions.setOptions(null);
    Manifest noStorage = manifest(CLUSTER, false);
    noStorage.getOptions().setStorage(EnumSet.noneOf(StorageMode.class));

    assertRefused(BackupErrorCode.BACKUP_CORRUPT, noSource, false);
    assertRefused(BackupErrorCode.BACKUP_CORRUPT, noOptions, false);
    assertRefused(BackupErrorCode.BACKUP_CORRUPT, noStorage, false);
  }

  @Test
  public void unknownClusterIsNotTheSame() {
    Manifest manifest = manifest(CLUSTER, false);
    assertFalse(BackupCompatibility.isSameCluster(manifest, null));
    assertFalse(BackupCompatibility.isSameCluster(manifest, "c1"));
    manifest.getSource().setClusterId("c1");
    assertTrue(BackupCompatibility.isSameCluster(manifest, "c1"));
    assertFalse(BackupCompatibility.isSameCluster(manifest, "c2"));
  }

  private static BackupException assertRefused(BackupErrorCode code, Manifest manifest,
    boolean clusterNamespaceMapping) {
    BackupException e = assertThrows(BackupException.class,
      () -> BackupCompatibility.check(manifest, CLUSTER, clusterNamespaceMapping));
    assertEquals(code, e.getCode());
    assertEquals("b1", e.getObjectName());
    return e;
  }

  private static Manifest manifest(long catalogVersion, boolean namespaceMapping) {
    SourceInfo source = new SourceInfo();
    source.setCatalogVersion(catalogVersion);
    source.setNamespaceMapping(namespaceMapping);
    BackupOptions options = new BackupOptions();
    options.setStorage(EnumSet.of(StorageMode.IN_CLUSTER));
    Manifest manifest = new Manifest();
    manifest.setBackupId("b1");
    manifest.setSource(source);
    manifest.setOptions(options);
    return manifest;
  }
}
