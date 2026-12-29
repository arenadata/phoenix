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
package org.apache.phoenix.backup.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.phoenix.schema.PTable;

/**
 * One Phoenix object in backup manifest.
 */
public class BackupObject {

  private int id;
  private String tenantId;
  private String schema;
  private String name;
  private ObjectKind type;
  /** {@link org.apache.phoenix.schema.PTable.IndexType} */
  private String indexType;
  private Integer parentId;
  /** HBase table data {@code SALES:ORDERS} */
  private String physicalTable;
  /** {@link org.apache.phoenix.schema.PIndexState} */
  private String indexState;
  private long tableSeqNum;
  private Long lastDdlTimestamp;
  private boolean multiTenant;
  private String viewIndexId;
  private String viewIndexIdType;

  @JsonIgnore
  public ObjectRef ref() {
    return ObjectRef.of(tenantId, schema, name);
  }

  @JsonIgnore
  public boolean isLocalIndex() {
    return PTable.IndexType.LOCAL.name().equals(indexType);
  }

  public int getId() {
    return id;
  }

  public void setId(int id) {
    this.id = id;
  }

  public String getTenantId() {
    return tenantId;
  }

  public void setTenantId(String tenantId) {
    this.tenantId = tenantId;
  }

  public String getSchema() {
    return schema;
  }

  public void setSchema(String schema) {
    this.schema = schema;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public ObjectKind getType() {
    return type;
  }

  public void setType(ObjectKind type) {
    this.type = type;
  }

  public String getIndexType() {
    return indexType;
  }

  public void setIndexType(String indexType) {
    this.indexType = indexType;
  }

  public Integer getParentId() {
    return parentId;
  }

  public void setParentId(Integer parentId) {
    this.parentId = parentId;
  }

  public String getPhysicalTable() {
    return physicalTable;
  }

  public void setPhysicalTable(String physicalTable) {
    this.physicalTable = physicalTable;
  }

  public String getIndexState() {
    return indexState;
  }

  public void setIndexState(String indexState) {
    this.indexState = indexState;
  }

  public long getTableSeqNum() {
    return tableSeqNum;
  }

  public void setTableSeqNum(long tableSeqNum) {
    this.tableSeqNum = tableSeqNum;
  }

  public Long getLastDdlTimestamp() {
    return lastDdlTimestamp;
  }

  public void setLastDdlTimestamp(Long lastDdlTimestamp) {
    this.lastDdlTimestamp = lastDdlTimestamp;
  }

  public boolean isMultiTenant() {
    return multiTenant;
  }

  public void setMultiTenant(boolean multiTenant) {
    this.multiTenant = multiTenant;
  }

  public String getViewIndexId() {
    return viewIndexId;
  }

  public void setViewIndexId(String viewIndexId) {
    this.viewIndexId = viewIndexId;
  }

  public String getViewIndexIdType() {
    return viewIndexIdType;
  }

  public void setViewIndexIdType(String viewIndexIdType) {
    this.viewIndexIdType = viewIndexIdType;
  }
}
