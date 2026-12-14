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

public class SourceInfo {
  private String clusterId;
  private String hbaseVersion;
  private String phoenixVersion;
  private long catalogVersion;
  private boolean namespaceMapping;

  public String getClusterId() {
    return clusterId;
  }

  public void setClusterId(String clusterId) {
    this.clusterId = clusterId;
  }

  public String getHbaseVersion() {
    return hbaseVersion;
  }

  public void setHbaseVersion(String hbaseVersion) {
    this.hbaseVersion = hbaseVersion;
  }

  public String getPhoenixVersion() {
    return phoenixVersion;
  }

  public void setPhoenixVersion(String phoenixVersion) {
    this.phoenixVersion = phoenixVersion;
  }

  public long getCatalogVersion() {
    return catalogVersion;
  }

  public void setCatalogVersion(long catalogVersion) {
    this.catalogVersion = catalogVersion;
  }

  public boolean isNamespaceMapping() {
    return namespaceMapping;
  }

  public void setNamespaceMapping(boolean namespaceMapping) {
    this.namespaceMapping = namespaceMapping;
  }
}
