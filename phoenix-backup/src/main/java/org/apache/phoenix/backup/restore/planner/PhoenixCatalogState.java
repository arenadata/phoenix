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
import java.util.Objects;
import org.apache.phoenix.schema.PTable;

public class PhoenixCatalogState {

  private final boolean present;
  private final String type;
  private final String parent;
  private final String physicalTable;
  private final Long sequence;
  private final Long lastDdlTimestamp;
  private final Long catalogTimestamp;
  private final Long catalogLastDdlTimestamp;

  @JsonCreator
  private PhoenixCatalogState(@JsonProperty(value = "present", required = true) boolean present,
    @JsonProperty("type") String type, @JsonProperty("parent") String parent,
    @JsonProperty("physicalTable") String physicalTable, @JsonProperty("sequence") Long sequence,
    @JsonProperty("lastDdlTimestamp") Long lastDdlTimestamp,
    @JsonProperty("catalogTimestamp") Long catalogTimestamp,
    @JsonProperty("catalogLastDdlTimestamp") Long catalogLastDdlTimestamp) {
    this.present = present;
    this.type = type;
    this.parent = parent;
    this.physicalTable = physicalTable;
    this.sequence = sequence;
    this.lastDdlTimestamp = lastDdlTimestamp;
    this.catalogTimestamp = catalogTimestamp;
    this.catalogLastDdlTimestamp = catalogLastDdlTimestamp;
  }

  PhoenixCatalogState(PTable table) {
    this(table, table == null ? null : table.getLastDDLTimestamp());
  }

  PhoenixCatalogState(PTable table, Long catalogLastDdlTimestamp) {
    this.catalogLastDdlTimestamp = catalogLastDdlTimestamp;
    present = table != null;
    type = present ? table.getType().name() : null;
    parent = present && table.getParentName() != null ? table.getParentName().getString() : null;
    physicalTable = present ? table.getPhysicalName().getString() : null;
    sequence = present ? table.getSequenceNumber() : null;
    lastDdlTimestamp = present ? table.getLastDDLTimestamp() : null;
    catalogTimestamp = present ? table.getTimeStamp() : null;
  }

  public boolean isPresent() {
    return present;
  }

  public String getType() {
    return type;
  }

  public String getParent() {
    return parent;
  }

  public String getPhysicalTable() {
    return physicalTable;
  }

  public Long getSequence() {
    return sequence;
  }

  public Long getLastDdlTimestamp() {
    return lastDdlTimestamp;
  }

  public Long getCatalogTimestamp() {
    return catalogTimestamp;
  }

  public Long getCatalogLastDdlTimestamp() {
    return catalogLastDdlTimestamp;
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof PhoenixCatalogState)) {
      return false;
    }
    PhoenixCatalogState that = (PhoenixCatalogState) other;
    return present == that.present && Objects.equals(type, that.type)
      && Objects.equals(parent, that.parent) && Objects.equals(physicalTable, that.physicalTable)
      && Objects.equals(sequence, that.sequence)
      && Objects.equals(lastDdlTimestamp, that.lastDdlTimestamp)
      && Objects.equals(catalogTimestamp, that.catalogTimestamp)
      && Objects.equals(catalogLastDdlTimestamp, that.catalogLastDdlTimestamp);
  }

  @Override
  public int hashCode() {
    return Objects.hash(present, type, parent, physicalTable, sequence, lastDdlTimestamp,
      catalogTimestamp, catalogLastDdlTimestamp);
  }
}
