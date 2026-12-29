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
package org.apache.phoenix.backup.journal.model;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.phoenix.backup.verify.VerifyReport;

@JsonIgnoreProperties(ignoreUnknown = true)
@JsonAutoDetect(fieldVisibility = Visibility.ANY, getterVisibility = Visibility.NONE,
    isGetterVisibility = Visibility.NONE)
public class VerificationResult {

  private final List<VerifyReport.IndexResult> indexes = new ArrayList<>();
  private final List<String> warnings = new ArrayList<>();

  private long phoenixRowCount;

  public static VerificationResult passed(VerifyReport report, List<String> warnings) {
    VerificationResult result = new VerificationResult();
    result.phoenixRowCount = report.getPhoenixRowCount();
    result.indexes.addAll(report.getIndexes());
    result.warnings.addAll(warnings);
    return result;
  }

  public static VerificationResult nothingToVerify(List<String> warnings) {
    VerificationResult result = new VerificationResult();
    result.warnings.addAll(warnings);
    return result;
  }

  public long getPhoenixRowCount() {
    return phoenixRowCount;
  }

  public List<VerifyReport.IndexResult> getIndexes() {
    return Collections.unmodifiableList(indexes);
  }

  public List<String> getWarnings() {
    return Collections.unmodifiableList(warnings);
  }
}
