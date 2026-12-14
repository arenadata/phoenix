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

import java.util.List;
import java.util.Map;

/**
 * Backup metadata, contains what was backed up and from where. It is written last, so backup
 * without it is incomplete.
 */
public class Manifest {

  private int formatVersion;
  private String backupId;
  private String createdAt;
  private String createdBy;
  private ToolInfo tool;
  private SourceInfo source;
  private BackupOptions options;
  private List<BackupObject> objects;
  private List<PhysicalTableEntry> physicalTables;
  private List<SequenceEntry> sequences;
  private Map<String, MetadataFileEntry> metadataFiles;
  private ConsistencyInfo consistency;
  private List<String> warnings;

  public int getFormatVersion() {
    return formatVersion;
  }

  public void setFormatVersion(int formatVersion) {
    this.formatVersion = formatVersion;
  }

  public String getBackupId() {
    return backupId;
  }

  public void setBackupId(String backupId) {
    this.backupId = backupId;
  }

  public String getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(String createdAt) {
    this.createdAt = createdAt;
  }

  public String getCreatedBy() {
    return createdBy;
  }

  public void setCreatedBy(String createdBy) {
    this.createdBy = createdBy;
  }

  public ToolInfo getTool() {
    return tool;
  }

  public void setTool(ToolInfo tool) {
    this.tool = tool;
  }

  public SourceInfo getSource() {
    return source;
  }

  public void setSource(SourceInfo source) {
    this.source = source;
  }

  public BackupOptions getOptions() {
    return options;
  }

  public void setOptions(BackupOptions options) {
    this.options = options;
  }

  public List<BackupObject> getObjects() {
    return objects;
  }

  public void setObjects(List<BackupObject> objects) {
    this.objects = objects;
  }

  public List<PhysicalTableEntry> getPhysicalTables() {
    return physicalTables;
  }

  public void setPhysicalTables(List<PhysicalTableEntry> physicalTables) {
    this.physicalTables = physicalTables;
  }

  public List<SequenceEntry> getSequences() {
    return sequences;
  }

  public void setSequences(List<SequenceEntry> sequences) {
    this.sequences = sequences;
  }

  public Map<String, MetadataFileEntry> getMetadataFiles() {
    return metadataFiles;
  }

  public void setMetadataFiles(Map<String, MetadataFileEntry> metadataFiles) {
    this.metadataFiles = metadataFiles;
  }

  public ConsistencyInfo getConsistency() {
    return consistency;
  }

  public void setConsistency(ConsistencyInfo consistency) {
    this.consistency = consistency;
  }

  public List<String> getWarnings() {
    return warnings;
  }

  public void setWarnings(List<String> warnings) {
    this.warnings = warnings;
  }
}
