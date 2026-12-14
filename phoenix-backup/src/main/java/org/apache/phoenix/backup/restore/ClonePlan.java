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
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class ClonePlan {

  public enum StepKind {
    /** Copy an exported snapshot from the backup into the cluster. */
    IMPORT_SNAPSHOT,
    /** Clone snapshot as a new HBase table */
    CLONE_SNAPSHOT,
    /** Write an object rewritten catalog rows with the server create call. */
    WRITE_METADATA,
    /** Create the clone local index ID sequence */
    CREATE_INDEX_ID_SEQUENCE,
    /** Check the clone with the table verifier. */
    VERIFY
  }

  public static class Step {
    private final StepKind kind;
    private final String source;
    private final String target;
    private final String detail;

    public Step(StepKind kind, String source, String target, String detail) {
      this.kind = kind;
      this.source = source;
      this.target = target;
      this.detail = detail;
    }

    public StepKind getKind() {
      return kind;
    }

    public String getSource() {
      return source;
    }

    public String getTarget() {
      return target;
    }

    public String getDetail() {
      return detail;
    }

    @Override
    public String toString() {
      return kind + " " + target + ": " + detail;
    }
  }

  private final List<Step> steps = new ArrayList<>();

  void add(StepKind kind, String source, String target, String detail) {
    steps.add(new Step(kind, source, target, detail));
  }

  public List<Step> getSteps() {
    return Collections.unmodifiableList(steps);
  }

  public String print() {
    return IntStream.range(0, steps.size())
      .mapToObj(i -> String.format("%2d. %s%n", i + 1, steps.get(i))).collect(Collectors.joining());
  }
}
