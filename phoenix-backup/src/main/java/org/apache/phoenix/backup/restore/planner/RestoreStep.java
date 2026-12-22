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

public class RestoreStep {

  private final RestorePhase phase;
  private final String description;

  @JsonCreator
  RestoreStep(@JsonProperty(value = "phase", required = true) RestorePhase phase,
    @JsonProperty("description") String description) {
    this.phase = phase;
    this.description = description;
  }

  public RestorePhase getPhase() {
    return phase;
  }

  public String getDescription() {
    return description;
  }

  @Override
  public boolean equals(Object other) {
    return this == other || other instanceof RestoreStep && phase == ((RestoreStep) other).phase;
  }

  @Override
  public int hashCode() {
    return Objects.hash(phase);
  }
}
