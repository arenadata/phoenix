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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.restore.planner.HBaseStorageState;
import org.apache.phoenix.backup.verify.VerifyReport;
import org.junit.Test;

public class BaseCommandTest {

  @Test
  public void testPrintsVerificationWarnings() throws Exception {
    VerifyReport report = new VerifyReport();
    report.skipIndex("T_IDX", "DISABLE");
    VerificationResult verification = VerificationResult.passed(report, report.warnings());

    assertEquals("Warning: T_IDX is DISABLE, not ACTIVE, so it wasn't verified\n",
      printed(verification));
    assertEquals("", printed(VerificationResult.nothingToVerify(Collections.emptyList())));
    assertEquals("a restore that never got to verification", "", printed(null));
  }

  @Test
  public void testWarnsOnlyAboutTablesThatTheRestoreHadToCreate() throws Exception {
    Map<String, HBaseStorageState> before = new TreeMap<>();
    before.put("T", state(true));
    assertEquals(Collections.emptyList(), ResumeCommand.lateTableWarnings(before));
    before.put("T_IDX", state(false));
    List<String> warnings = ResumeCommand.lateTableWarnings(before);
    assertEquals(warnings.toString(), 1, warnings.size());
    assertTrue(warnings.get(0), warnings.get(0).contains("create table T_IDX "));
    assertTrue(warnings.get(0), warnings.get(0).contains("--dry-run"));
  }

  private static HBaseStorageState state(boolean present) throws Exception {
    return new ObjectMapper().readValue(
      "{\"present\":" + present + ",\"enabled\":" + present + ",\"regions\":[]}",
      HBaseStorageState.class);
  }

  private static String printed(VerificationResult verification) throws Exception {
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    PrintStream stream = new PrintStream(err, true, "UTF-8");
    BaseCommand.printWarnings(verification, new Output(stream, stream, false));
    return err.toString("UTF-8").replace(System.lineSeparator(), "\n");
  }
}
