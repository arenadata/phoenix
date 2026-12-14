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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.phoenix.backup.verify.VerifyReport;

public class CloneResult {

  private final String operationId;
  private final ClonePlan plan;
  private final VerifyReport report;
  private final Map<String, String> createdObjects;
  private final List<String> warnings;

  public CloneResult(String operationId, ClonePlan plan, VerifyReport report,
    Map<String, String> createdObjects, List<String> warnings) {
    this.operationId = operationId;
    this.plan = plan;
    this.report = report;
    this.createdObjects = Collections.unmodifiableMap(new LinkedHashMap<>(createdObjects));
    this.warnings = Collections.unmodifiableList(new ArrayList<>(warnings));
  }

  public String getOperationId() {
    return operationId;
  }

  public ClonePlan getPlan() {
    return plan;
  }

  public VerifyReport getReport() {
    return report;
  }

  public Map<String, String> getCreatedObjects() {
    return createdObjects;
  }

  public List<String> getWarnings() {
    return warnings;
  }
}
