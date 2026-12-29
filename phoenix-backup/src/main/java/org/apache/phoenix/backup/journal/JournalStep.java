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
package org.apache.phoenix.backup.journal;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;
import org.apache.phoenix.backup.journal.model.StepProgress;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.apache.phoenix.backup.restore.planner.RestoreStep;

@JsonIgnoreProperties(ignoreUnknown = true)
@JsonAutoDetect(fieldVisibility = Visibility.ANY, getterVisibility = Visibility.NONE,
    isGetterVisibility = Visibility.NONE)
public class JournalStep {

  private RestorePhase phase;
  private StepProgress progress;
  private String startedAt;
  private String completedAt;

  static JournalStep pending(RestoreStep action) {
    JournalStep step = new JournalStep();
    step.phase = action.getPhase();
    step.progress = StepProgress.PENDING;
    return step;
  }

  void begin() {
    progress = StepProgress.IN_PROGRESS;
    startedAt = Instant.now().toString();
    completedAt = null;
  }

  void reset() {
    progress = StepProgress.PENDING;
    startedAt = null;
    completedAt = null;
  }

  void complete() {
    progress = StepProgress.DONE;
    completedAt = Instant.now().toString();
  }

  public RestorePhase getPhase() {
    return phase;
  }

  public StepProgress getProgress() {
    return progress;
  }

  public String getStartedAt() {
    return startedAt;
  }

  public String getCompletedAt() {
    return completedAt;
  }
}
