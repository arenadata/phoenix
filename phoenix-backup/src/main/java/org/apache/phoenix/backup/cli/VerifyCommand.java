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

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.verify.TableVerifier;
import org.apache.phoenix.backup.verify.VerifyReport;
import org.apache.phoenix.jdbc.PhoenixConnection;

import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;

class VerifyCommand extends BaseCommand {

  private static final String TABLE = "table";

  @Override
  String name() {
    return "verify";
  }

  @Override
  String description() {
    return "Check that table rows and indexes match, changes nothing";
  }

  @Override
  Options options() {
    return new Options()
      .addOption(required(TABLE, "name", "the table to check, e.g. SALES.ORDERS"));
  }

  @Override
  int execute(CommandLine cmd, Configuration conf, Output out) throws Exception {
    String table = cmd.getOptionValue(TABLE);
    VerifyReport report;
    PhoenixConnection conn = connect(conf);
    try {
      report = new TableVerifier(conn, conf).verify(table);
      report.enable(VerifyReport.Setting.REQUIRE_ALL_INDEXES);
    } finally {
      closeQuietly(conn);
    }
    printWarnings(report.warnings(), out);
    Map<String, Object> json = new LinkedHashMap<>();
    json.put("table", report.getTable());
    json.put("passed", report.passed());
    json.put("problems", report.errors());
    json.put("warnings", report.warnings());
    json.put("verification", report);
    if (!report.passed()) {
      return out.error(new BackupException(BackupErrorCode.VERIFICATION_FAILED, report.getTable(),
        String.join("; ", report.errors()),
        "rebuild a global index with IndexTool, drop and recreate a local index, then verify"
          + " again"),
        json);
    }
    out.result(json, "Table " + report.getTable() + " passed verification: "
      + report.getPhoenixRowCount() + " rows, " + report.getIndexes().size() + " indexes");
    return 0;
  }
}
