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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.TableName;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.model.BackupObject;
import org.apache.phoenix.backup.model.Manifest;
import org.apache.phoenix.backup.model.ObjectKind;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.util.SchemaUtil;

/**
 * The new names of a cloned table and its indexes, both the Phoenix names and the HBase table
 * names.
 * <ul>
 * <li>The table gets the requested target name.</li>
 * <li>Each index gets {@code <target schema>.<TARGET_TABLE>_<INDEX>}, unless overridden. An index
 * is always in its table's schema.</li>
 * <li>HBase table names are {@code SCHEMA.NAME}, or {@code SCHEMA:NAME} with namespace mapping. A
 * local index has no HBase table of its own: it lives in its table's.</li>
 * </ul>
 * Names given by the user are normalized as in Phoenix SQL: upper case unless double-quoted.
 */
public class NameMapper {

  private final ObjectRef backupTable;
  private final ObjectRef cloneTable;
  private final boolean namespaceMapped;
  private final Map<ObjectRef, ObjectRef> backupObjName2CloneObjName;
  private final Map<String, String> backupName2CloneName;
  private final Map<String, String> backupPhysical2ClonePhysical;

  private NameMapper(ObjectRef backupTable, ObjectRef cloneTable, boolean namespaceMapped,
    Map<ObjectRef, ObjectRef> backupObjName2CloneObjName, Map<String, String> backupName2CloneName,
    Map<String, String> backupPhysical2ClonePhysical) {
    this.backupTable = backupTable;
    this.cloneTable = cloneTable;
    this.namespaceMapped = namespaceMapped;
    this.backupObjName2CloneObjName = Collections.unmodifiableMap(backupObjName2CloneObjName);
    this.backupName2CloneName = backupName2CloneName;
    this.backupPhysical2ClonePhysical = backupPhysical2ClonePhysical;
  }

  /** It returns full object name with tenant, schema and name */
  public ObjectRef getCloneObjName(ObjectRef backupObjName) {
    return safeGet(backupObjName2CloneObjName, backupObjName, "backup object name");
  }

  /** It returns only clone name without schema */
  public String getCloneName(String backupName) {
    return safeGet(backupName2CloneName, backupName, "backup name");
  }

  /** It returns HBase physical table name */
  public String getClonePhysicalName(String backupPhysicalName) {
    return safeGet(backupPhysical2ClonePhysical, backupPhysicalName, "HBase table");
  }

  public Map<ObjectRef, ObjectRef> backupObjName2CloneObjName() {
    return backupObjName2CloneObjName;
  }

  public ObjectRef getBackupTable() {
    return backupTable;
  }

  public ObjectRef getCloneTable() {
    return cloneTable;
  }

  public boolean isNamespaceMapped() {
    return namespaceMapped;
  }

  public static NameMapper build(Manifest manifest, String sourceTable, String targetTable,
    Map<String, String> indexNameOverrides, boolean namespaceMapped) throws BackupException {
    if (StringUtils.isEmpty(sourceTable)) {
      throw usageError(null, "no source table given", "give the table in the backup to clone");
    }
    if (StringUtils.isEmpty(targetTable)) {
      throw usageError(null, "no target table given", "give the name of the new table");
    }
    BackupObject table = requireTable(manifest, ObjectRef.normalizeFullName(sourceTable));
    String tenantId = table.getTenantId();
    ObjectRef target = ref(tenantId, ObjectRef.normalizeFullName(targetTable));

    Map<String, BackupObject> currentIndexes = manifest.getObjects().stream().filter(
      obj -> obj.getType() == ObjectKind.INDEX && Objects.equals(obj.getParentId(), table.getId()))
      .collect(Collectors.toMap(obj -> obj.ref().getFullName(), Function.identity(), (a, b) -> b,
        LinkedHashMap::new));

    Map<String, String> newIndexNames = new HashMap<>();
    if (indexNameOverrides != null) {
      for (Map.Entry<String, String> entry : indexNameOverrides.entrySet()) {
        String index = ObjectRef.normalizeFullName(entry.getKey());
        if (!currentIndexes.containsKey(index)) {
          String idxErrorText = currentIndexes.isEmpty()
            ? "remove the index name override: the table has no indexes"
            : "override one of " + String.join(", ", currentIndexes.keySet());
          throw usageError(index, String.format("%s is not an index of %s in backup %s", index,
            table.ref().getFullName(), manifest.getBackupId()), idxErrorText);
        }
        newIndexNames.put(index, ObjectRef.normalizeFullName(entry.getValue()));
      }
    }

    Map<ObjectRef, ObjectRef> backupObjName2CloneObjName = new LinkedHashMap<>();
    backupObjName2CloneObjName.put(table.ref(), target);

    for (BackupObject index : currentIndexes.values()) {
      String overrideIndexName = newIndexNames.get(index.ref().getFullName());
      ObjectRef indexTargetRef = overrideIndexName == null
        ? ObjectRef.of(tenantId, target.getSchema(), target.getName() + "_" + index.getName())
        : ref(tenantId, overrideIndexName);
      if (!Objects.equals(indexTargetRef.getSchema(), target.getSchema())) {
        throw usageError(indexTargetRef.getFullName(),
          "index " + indexTargetRef.getFullName() + " can't be created: an index must have the same"
            + " schema as its table " + target.getFullName(),
          "use --map " + index.ref().getFullName() + "="
            + SchemaUtil.getTableName(target.getSchema(), indexTargetRef.getName()));
      }
      backupObjName2CloneObjName.put(index.ref(), indexTargetRef);
    }

    Set<ObjectRef> usedCloneNames = new HashSet<>();
    Map<String, String> backupName2CloneName = new HashMap<>();
    Map<String, String> backupPhysical2ClonePhysical = new HashMap<>();

    List<BackupObject> clonedObjects = new ArrayList<>();
    clonedObjects.add(table);
    clonedObjects.addAll(currentIndexes.values());

    for (BackupObject obj : clonedObjects) {
      ObjectRef objRef = backupObjName2CloneObjName.get(obj.ref());
      if (!usedCloneNames.add(objRef)) {
        throw usageError(objRef.getFullName(), "two objects would be named " + objRef.getFullName(),
          "override the index names so that each is unique");
      }

      String physicalName =
        SchemaUtil.getPhysicalHBaseTableName(objRef.getSchema(), objRef.getName(), namespaceMapped)
          .getString();
      try {
        TableName.valueOf(physicalName);
      } catch (IllegalArgumentException e) {
        throw usageError(objRef.getFullName(),
          objRef.getFullName() + " can't be an HBase table name: " + e.getMessage(),
          "use letters, digits, '_', '-' and '.' only");
      }

      backupName2CloneName.put(obj.getName(), objRef.getName());

      if (!PTable.IndexType.LOCAL.name().equals(obj.getIndexType())) {
        backupPhysical2ClonePhysical.put(obj.getPhysicalTable(), physicalName);
      }
    }
    return new NameMapper(table.ref(), target, namespaceMapped, backupObjName2CloneObjName,
      backupName2CloneName, backupPhysical2ClonePhysical);
  }

  private static BackupObject requireTable(Manifest manifest, String tableFullName)
    throws BackupException {
    List<String> tables =
      manifest.getObjects().stream().filter(obj -> ObjectKind.TABLE.equals(obj.getType()))
        .map(obj -> obj.ref().getFullName()).collect(Collectors.toList());
    return manifest.getObjects().stream().filter(obj -> ObjectKind.TABLE.equals(obj.getType()))
      .filter(obj -> obj.ref().getFullName().equals(tableFullName)).findFirst()
      .orElseThrow(() -> usageError(tableFullName,
        "backup " + manifest.getBackupId() + " has no table " + tableFullName,
        "clone one of " + String.join(", ", tables)));
  }

  private static ObjectRef ref(String tenantId, String fullName) {
    return ObjectRef.of(tenantId, SchemaUtil.getSchemaNameFromFullName(fullName),
      SchemaUtil.getTableNameFromFullName(fullName));
  }

  private static <K> K safeGet(Map<K, K> map, K key, String requestedObj) {
    K value = map.get(key);
    if (value == null) {
      throw new IllegalArgumentException("no new name for " + requestedObj + " " + key);
    }
    return value;
  }

  private static BackupException usageError(String objectName, String message, String nextStep) {
    return new BackupException(BackupErrorCode.USAGE, objectName, message, nextStep);
  }
}
