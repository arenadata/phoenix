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

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

public class BackupOptions {

  private List<String> tables;
  private String tenants;
  private List<String> sequences;
  private boolean indexData;
  private Set<StorageMode> storage;

  public List<String> getTables() {
    return tables;
  }

  public void setTables(List<String> tables) {
    this.tables = tables;
  }

  public String getTenants() {
    return tenants;
  }

  public void setTenants(String tenants) {
    this.tenants = tenants;
  }

  public List<String> getSequences() {
    return sequences;
  }

  public void setSequences(List<String> sequences) {
    this.sequences = sequences;
  }

  public boolean isIndexData() {
    return indexData;
  }

  public void setIndexData(boolean indexData) {
    this.indexData = indexData;
  }

  public Set<StorageMode> getStorage() {
    return storage;
  }

  public void setStorage(Set<StorageMode> storage) {
    this.storage = storage == null || storage.isEmpty() ? storage : EnumSet.copyOf(storage);
  }
}
