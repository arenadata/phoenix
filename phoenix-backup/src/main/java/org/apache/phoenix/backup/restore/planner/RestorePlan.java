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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Everything a restore will do to one table: its steps, the differences between the backup and the
 * live table, and conflicts that prevent the restore. A dry run only prints the plan. A real
 * restore saves it in the journal, so resume and rollback can use it after a crash.
 * <p>
 * The plan also records how the table looked when it was made. If that changes before the restore
 * starts, the restore stops.
 */
public class RestorePlan {

  private final List<RestoreStep> actions = new ArrayList<>();
  private final List<String> differences = new ArrayList<>();
  private final List<String> conflicts = new ArrayList<>();
  private final Map<String, String> snapshots = new TreeMap<>();
  private final Set<String> imports = new TreeSet<>();
  private final Set<String> offlineTables = new TreeSet<>();
  private final Set<String> postBackupIndexes = new TreeSet<>();
  private final Map<String, PhoenixCatalogState> phoenixStates = new TreeMap<>();
  private final Map<String, HBaseStorageState> hbaseStates = new TreeMap<>();

  private final String backupId;
  private final String table;
  private final String clusterId;
  private final String manifestChecksum;
  private final NewIndexPolicy newIndexPolicy;

  private boolean localIndexSequencePresent;

  public RestorePlan(RestoreRequest request, String clusterId) {
    this(request, clusterId, null);
  }

  RestorePlan(RestoreRequest request, String clusterId, String manifestChecksum) {
    this(request.getBackupId(), request.getTable(), clusterId, manifestChecksum,
      request.getNewIndexPolicy());
  }

  private RestorePlan(String backupId, String table, String clusterId, String manifestChecksum,
    NewIndexPolicy newIndexPolicy) {
    this.backupId = backupId;
    this.table = table;
    this.clusterId = clusterId;
    this.manifestChecksum = manifestChecksum;
    this.newIndexPolicy = Objects.requireNonNull(newIndexPolicy);
  }

  @JsonCreator
  private RestorePlan(@JsonProperty(value = "backupId", required = true) String backupId,
    @JsonProperty(value = "table", required = true) String table,
    @JsonProperty(value = "clusterId", required = true) String clusterId,
    @JsonProperty(value = "manifestChecksum", required = true) String manifestChecksum,
    @JsonProperty(value = "newIndexPolicy", required = true) NewIndexPolicy newIndexPolicy,
    @JsonProperty(value = "localIndexSequencePresent",
        required = true) boolean localIndexSequencePresent,
    @JsonProperty(value = "actions", required = true) List<RestoreStep> actions,
    @JsonProperty(value = "snapshots", required = true) Map<String, String> snapshots,
    @JsonProperty(value = "imports", required = true) Set<String> imports,
    @JsonProperty(value = "differences", required = true) List<String> differences,
    @JsonProperty(value = "conflicts", required = true) List<String> conflicts,
    @JsonProperty(value = "offlineTables", required = true) Set<String> offlineTables,
    @JsonProperty(value = "postBackupIndexes", required = true) Set<String> postBackupIndexes,
    @JsonProperty(value = "phoenixStates", required = true) Map<String,
      PhoenixCatalogState> phoenixStates,
    @JsonProperty(value = "hbaseStates", required = true) Map<String,
      HBaseStorageState> hbaseStates) {
    this(backupId, table, clusterId, manifestChecksum, newIndexPolicy);
    this.localIndexSequencePresent = localIndexSequencePresent;
    this.actions.addAll(actions);
    this.snapshots.putAll(snapshots);
    this.imports.addAll(imports);
    this.differences.addAll(differences);
    this.conflicts.addAll(conflicts);
    this.offlineTables.addAll(offlineTables);
    this.phoenixStates.putAll(phoenixStates);
    this.hbaseStates.putAll(hbaseStates);
    this.postBackupIndexes.addAll(postBackupIndexes);
  }

  public String getBackupId() {
    return backupId;
  }

  public String getTable() {
    return table;
  }

  public String getClusterId() {
    return clusterId;
  }

  public String getManifestChecksum() {
    return manifestChecksum;
  }

  public NewIndexPolicy getNewIndexPolicy() {
    return newIndexPolicy;
  }

  public boolean isLocalIndexSequencePresent() {
    return localIndexSequencePresent;
  }

  public List<RestoreStep> getActions() {
    return Collections.unmodifiableList(actions);
  }

  public boolean hasActions() {
    return !actions.isEmpty();
  }

  @JsonProperty(access = JsonProperty.Access.READ_ONLY)
  public List<String> getSteps() {
    List<String> steps = new ArrayList<>();
    for (RestoreStep action : actions) {
      steps.add(action.getDescription());
    }
    return Collections.unmodifiableList(steps);
  }

  /** HBase tables that the restore puts in place, with their snapshots in the backup */
  public Map<String, String> getSnapshots() {
    return Collections.unmodifiableMap(snapshots);
  }

  /** HBase tables whose snapshot isn't in the cluster and must be imported from the backup */
  public Set<String> getImports() {
    return Collections.unmodifiableSet(imports);
  }

  public List<String> getDifferences() {
    return Collections.unmodifiableList(differences);
  }

  public List<String> getConflicts() {
    return Collections.unmodifiableList(conflicts);
  }

  public boolean hasConflicts() {
    return !conflicts.isEmpty();
  }

  public Set<String> getOfflineTables() {
    return Collections.unmodifiableSet(offlineTables);
  }

  public Set<String> getPostBackupIndexes() {
    return Collections.unmodifiableSet(postBackupIndexes);
  }

  public Map<String, PhoenixCatalogState> getPhoenixStates() {
    return Collections.unmodifiableMap(phoenixStates);
  }

  public Map<String, HBaseStorageState> getHBaseStates() {
    return Collections.unmodifiableMap(hbaseStates);
  }

  public String print() {
    List<String> lines = new ArrayList<>();
    lines.add("Offline tables: " + String.join(", ", offlineTables));
    for (String difference : differences) {
      lines.add("Difference: " + difference);
    }
    for (String conflict : conflicts) {
      lines.add("Conflict: " + conflict);
    }
    for (String step : getSteps()) {
      lines.add("  " + step);
    }
    return String.join("\n", lines);
  }

  void recordTable(String name, PhoenixCatalogState state) {
    phoenixStates.put(name, state);
  }

  void recordStorage(String name, HBaseStorageState state) {
    hbaseStates.put(name, state);
  }

  void recordLocalIndexSequence(boolean present) {
    localIndexSequencePresent = present;
  }

  void addConflict(String conflict) {
    conflicts.add(conflict);
  }

  void addDifference(String difference) {
    differences.add(difference);
  }

  void markOffline(String name) {
    offlineTables.add(name);
  }

  void excludeOffline(String name) {
    offlineTables.remove(name);
  }

  void recordNewIndexes(Set<String> names) {
    postBackupIndexes.addAll(names);
  }

  void recordSnapshot(String hbaseTable, String snapshot) {
    snapshots.put(hbaseTable, snapshot);
  }

  void recordImport(String hbaseTable) {
    imports.add(hbaseTable);
  }

  void add(RestorePhase phase, String description) {
    actions.add(new RestoreStep(phase, description));
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof RestorePlan)) {
      return false;
    }
    RestorePlan that = (RestorePlan) other;
    return Objects.equals(backupId, that.backupId) && Objects.equals(table, that.table)
      && Objects.equals(clusterId, that.clusterId)
      && Objects.equals(manifestChecksum, that.manifestChecksum)
      && newIndexPolicy == that.newIndexPolicy
      && localIndexSequencePresent == that.localIndexSequencePresent
      && Objects.equals(actions, that.actions) && Objects.equals(snapshots, that.snapshots)
      && Objects.equals(imports, that.imports) && Objects.equals(conflicts, that.conflicts)
      && Objects.equals(offlineTables, that.offlineTables)
      && Objects.equals(postBackupIndexes, that.postBackupIndexes)
      && Objects.equals(phoenixStates, that.phoenixStates)
      && Objects.equals(hbaseStates, that.hbaseStates);
  }

  @Override
  public int hashCode() {
    return Objects.hash(backupId, table, clusterId, manifestChecksum, newIndexPolicy,
      localIndexSequencePresent, actions, snapshots, imports, conflicts, offlineTables,
      postBackupIndexes, phoenixStates, hbaseStates);
  }
}
