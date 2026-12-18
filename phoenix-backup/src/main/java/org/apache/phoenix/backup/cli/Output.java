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
package org.apache.phoenix.backup.cli;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import java.io.PrintStream;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.phoenix.backup.error.BackupException;

public class Output {

  private static final String SUCCEEDED = "SUCCEEDED";
  private static final String FAILED = "FAILED";

  private static final ObjectWriter JSON_WRITER =
    new ObjectMapper().writerWithDefaultPrettyPrinter();

  private final PrintStream out;
  private final PrintStream err;
  private final boolean json;

  private String command;
  private String operationId;

  public Output(PrintStream out, PrintStream err, boolean json) {
    this.out = out;
    this.err = err;
    this.json = json;
  }

  public void begin(String command, String operationId) {
    this.command = command;
    this.operationId = operationId;
    err.println("Operation " + operationId);
  }

  public String operationId() {
    return operationId;
  }

  public void progress(String line) {
    err.println(line);
  }

  public void result(Map<String, Object> fields, String text) throws JsonProcessingException {
    if (json) {
      Map<String, Object> doc = wrap(SUCCEEDED);
      doc.putAll(fields);
      out.println(JSON_WRITER.writeValueAsString(doc));
    } else {
      out.println(text);
    }
  }

  public int error(BackupException e) {
    return error(e, Collections.emptyMap());
  }

  public int error(BackupException e, Map<String, Object> fields) {
    err.println(e.getMessage());
    if (json) {
      Map<String, Object> doc = wrap(FAILED);
      doc.putAll(fields);
      Map<String, Object> error = new LinkedHashMap<>();
      error.put("code", e.getCode().name());
      error.put("exitCode", e.getCode().exitCode());
      error.put("object", e.getObjectName());
      error.put("message", e.getMessage());
      error.put("nextStep", e.getNextStep());
      doc.put("error", error);
      try {
        out.println(JSON_WRITER.writeValueAsString(doc));
      } catch (JsonProcessingException x) {
        err.println("Cannot write the error as JSON: " + x.getMessage());
      }
    }
    return e.getCode().exitCode();
  }

  private Map<String, Object> wrap(String status) {
    Map<String, Object> doc = new LinkedHashMap<>();
    doc.put("operationId", operationId);
    doc.put("command", command);
    doc.put("status", status);
    return doc;
  }
}
