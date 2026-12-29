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
import java.sql.SQLException;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.NamespaceNotFoundException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.phoenix.backup.catalog.CatalogRows;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.util.SchemaUtil;

/**
 * Checks that this cluster can use a backup, for both clone and restore.
 * <p>
 * Checks:
 * <ul>
 * <li>the manifest has a source cluster and a storage mode</li>
 * <li>the backup isn't from a newer Phoenix catalog version, whose rows this Phoenix may not
 * understand</li>
 * <li>the backup and the cluster have the same namespace mapping, which decides the HBase table
 * names</li>
 * </ul>
 */
public class BackupCompatibility {

  public static void check(Manifest manifest, PhoenixConnection connection)
    throws BackupException, SQLException {
    check(manifest, CatalogRows.catalogVersion(connection), SchemaUtil.isNamespaceMappingEnabled(
      PTableType.TABLE, connection.getQueryServices().getConfiguration()));
  }

  public static void check(Manifest manifest, long clusterVersion, boolean clusterNamespaceMapping)
    throws BackupException {
    String id = manifest.getBackupId();
    if (
      manifest.getSource() == null || manifest.getOptions() == null
        || manifest.getOptions().getStorage() == null
        || manifest.getOptions().getStorage().isEmpty()
    ) {
      throw new BackupException(BackupErrorCode.BACKUP_CORRUPT, id,
        "the manifest of backup " + id + " has no source cluster or storage mode",
        "use another backup");
    }
    long backupVersion = manifest.getSource().getCatalogVersion();
    if (backupVersion > clusterVersion) {
      throw new BackupException(BackupErrorCode.INCOMPATIBLE_VERSION, id,
        "backup " + id + " has catalog version " + backupVersion + ", newer than this cluster "
          + clusterVersion,
        "restore it on a cluster with the same or a newer Phoenix catalog version");
    }
    boolean backupNamespaceMapping = manifest.getSource().isNamespaceMapping();
    if (backupNamespaceMapping != clusterNamespaceMapping) {
      throw new BackupException(BackupErrorCode.INCOMPATIBLE_VERSION, id,
        "backup " + id + " was taken with namespace mapping " + onOff(backupNamespaceMapping)
          + ", this cluster has it " + onOff(clusterNamespaceMapping),
        "restore it on a cluster where phoenix.schema.isNamespaceMappingEnabled is "
          + backupNamespaceMapping);
    }
  }

  public static String clusterId(Admin admin) throws IOException {
    return admin.getClusterMetrics(EnumSet.of(ClusterMetrics.Option.CLUSTER_ID)).getClusterId();
  }

  /**
   * Compares the cluster of the backup with this one. If the ID of this cluster is unknown, the
   * backup may be from another cluster.
   */
  public static boolean isSameCluster(Manifest manifest, @Nullable String clusterId) {
    return isSameCluster(manifest.getSource().getClusterId(), clusterId);
  }

  public static boolean isSameCluster(String clusterId, @Nullable String otherClusterId) {
    return clusterId != null && clusterId.equals(otherClusterId);
  }

  /**
   * HBase can't clone snapshot into namespace that doesn't exist. With namespace mapping, CREATE
   * SCHEMA makes the schema namespace, and neither clone nor restore runs it.
   */
  public static void checkNamespacesExist(Admin admin, Collection<String> hbaseTables)
    throws BackupException {
    Set<String> namespaces = new LinkedHashSet<>();
    for (String table : hbaseTables) {
      String namespace = TableName.valueOf(table).getNamespaceAsString();
      if (!NamespaceDescriptor.DEFAULT_NAMESPACE_NAME_STR.equals(namespace)) {
        namespaces.add(namespace);
      }
    }
    for (String namespace : namespaces) {
      try {
        admin.getNamespaceDescriptor(namespace);
      } catch (NamespaceNotFoundException e) {
        throw new BackupException(BackupErrorCode.PRECONDITION_FAILED, namespace,
          "the HBase namespace " + namespace + " does not exist",
          "create the schema with CREATE SCHEMA " + SchemaUtil.getEscapedArgument(namespace)
            + ", then try again",
          e);
      } catch (IOException e) {
        throw BackupException.internalError(namespace,
          "cannot check whether HBase namespace " + namespace + " exists: " + e.getMessage(),
          "check that the cluster is reachable, then plan again", e);
      }
    }
  }

  private static String onOff(boolean on) {
    return on ? "on" : "off";
  }
}
