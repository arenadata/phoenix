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
import java.io.IOException;
import java.util.Collections;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionReplicaUtil;

/**
 * State of one HBase table when the restore was planned. Restore compares it with the live table
 * before replacing anything, and stops if the table has changed. Rollback uses it to recognize the
 * original table.
 */
public class HBaseStorageState {

  private final boolean present;
  private final boolean enabled;
  private final Set<String> owners;
  private final String descriptorParent;
  private final Set<String> regions;

  @JsonCreator
  HBaseStorageState(@JsonProperty(value = "present", required = true) boolean present,
    @JsonProperty(value = "enabled", required = true) boolean enabled,
    @JsonProperty("owners") Set<String> owners,
    @JsonProperty("descriptorParent") String descriptorParent,
    @JsonProperty(value = "regions", required = true) Set<String> regions) {
    this.present = present;
    this.enabled = enabled;
    this.owners =
      owners == null ? Collections.emptySet() : Collections.unmodifiableSet(new TreeSet<>(owners));
    this.descriptorParent = descriptorParent;
    this.regions = Collections.unmodifiableSet(new TreeSet<>(regions));
  }

  public boolean isPresent() {
    return present;
  }

  public boolean isEnabled() {
    return enabled;
  }

  public Set<String> getOwners() {
    return owners;
  }

  public String getDescriptorParent() {
    return descriptorParent;
  }

  public Set<String> getRegions() {
    return regions;
  }

  public static Set<String> readRegions(Admin admin, TableName table) throws IOException {
    Set<String> regionIds =
      admin.getRegions(table).stream().filter(RegionReplicaUtil::isDefaultReplica)
        .map(RegionInfo::getEncodedName).collect(Collectors.toCollection(TreeSet::new));
    if (regionIds.isEmpty()) {
      throw new IOException(
        "HBase table " + table + " has no regions, can't check if it's same table");
    }
    return regionIds;
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof HBaseStorageState)) {
      return false;
    }
    HBaseStorageState that = (HBaseStorageState) other;
    return present == that.present && enabled == that.enabled && Objects.equals(owners, that.owners)
      && Objects.equals(descriptorParent, that.descriptorParent)
      && Objects.equals(regions, that.regions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(present, enabled, owners, descriptorParent, regions);
  }
}
