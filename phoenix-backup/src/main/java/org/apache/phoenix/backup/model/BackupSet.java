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

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * The objects that backup covers.
 */
public class BackupSet {

  private final List<BackupObject> objects;
  private final List<String> warnings;

  public BackupSet(List<BackupObject> objects, List<String> warnings) {
    this.objects = Collections.unmodifiableList(new ArrayList<>(objects));
    this.warnings = Collections.unmodifiableList(new ArrayList<>(warnings));
  }

  public List<BackupObject> getObjects() {
    return objects;
  }

  public List<String> getWarnings() {
    return warnings;
  }

  public List<String> physicalTablesInSnapshotOrder() {
    Set<String> tables = new LinkedHashSet<>();
    for (BackupObject o : objects) {
      if (o.getType() == ObjectKind.TABLE) {
        tables.add(o.getPhysicalTable());
      }
    }
    for (BackupObject o : objects) {
      if (o.getType() == ObjectKind.INDEX && !"LOCAL".equals(o.getIndexType())) {
        tables.add(o.getPhysicalTable());
      }
    }
    return new ArrayList<>(tables);
  }
}
