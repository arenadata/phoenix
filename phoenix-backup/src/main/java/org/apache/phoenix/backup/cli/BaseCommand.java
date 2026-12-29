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

import java.io.IOException;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.SnapshotDescription;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.JournalStore;
import org.apache.phoenix.backup.journal.RestoreJournal;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.model.StorageMode;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.util.QueryUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Option;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;

public abstract class BaseCommand {

  private static final Logger LOG = LoggerFactory.getLogger(BaseCommand.class);

  /** Default backup root in hbase-site.xml --root overrides it. */
  public static final String ROOT_PROPERTY = "phoenix.backup.root";

  static final String JSON = "json";
  static final String HELP = "help";
  static final String ROOT = "root";
  static final String DRY_RUN = "dry-run";

  abstract String name();

  abstract String description();

  abstract Options options();

  abstract int execute(CommandLine cmd, Configuration conf, Output out) throws Exception;

  Options allOptions() {
    Options options = options();
    options
      .addOption(Option.builder().longOpt(JSON).desc("print the result as JSON on stdout").get());
    options.addOption(Option.builder("h").longOpt(HELP).desc("print this help").get());
    return options;
  }

  static Option required(String longOpt, String argName, String description) {
    return Option.builder().longOpt(longOpt).hasArg().argName(argName).required().desc(description)
      .get();
  }

  static Option optional(String longOpt, String argName, String description) {
    return Option.builder().longOpt(longOpt).hasArg().argName(argName).desc(description).get();
  }

  static Option flag(String longOpt, String description) {
    return Option.builder().longOpt(longOpt).desc(description).get();
  }

  static Option rootOption(String description) {
    return optional(ROOT, "dir", description + " (default: " + ROOT_PROPERTY + ")");
  }

  static String root(CommandLine cmd, Configuration conf) throws BackupException {
    String root = cmd.getOptionValue(ROOT, conf.get(ROOT_PROPERTY));
    if (root == null || root.trim().isEmpty()) {
      throw new BackupException(BackupErrorCode.USAGE, null, "no backup root given",
        "pass --root or set " + ROOT_PROPERTY + " in hbase-site.xml");
    }
    return root.trim();
  }

  static String formatStorage(Set<StorageMode> storage) {
    return storage == null || storage.isEmpty()
      ? "-"
      : storage.stream().map(StorageMode::name).collect(Collectors.joining(","));
  }

  static Set<String> clusterSnapshots(Configuration conf) throws IOException {
    try (Connection hbase = ConnectionFactory.createConnection(conf);
      Admin admin = hbase.getAdmin()) {
      return admin.listSnapshots().stream().map(SnapshotDescription::getName)
        .collect(Collectors.toSet());
    }
  }

  static void printWarnings(VerificationResult verification, Output out) {
    if (verification != null) {
      printWarnings(verification.getWarnings(), out);
    }
  }

  static Map<String, Object> rollbackFields(RestoreJournal journal) {
    Map<String, Object> fields = new LinkedHashMap<>();
    fields.put("state", journal.getState());
    fields.put("table", journal.getTable());
    fields.put("backupId", journal.getBackupId());
    fields.put("safetyBackupId", journal.getSafetyBackupId());
    fields.put("reverted", journal.isReverted());
    fields.put("rollback", journal.getRollback());
    fields.put("rollbackVerification", journal.getRollbackVerification());
    return fields;
  }

  static int restoreError(JournalStore journals, BackupException failure, Output out) {
    try {
      RestoreJournal journal = journals.find(out.operationId());
      printWarnings(journal.getRollbackVerification(), out);
      return out.error(failure, rollbackFields(journal));
    } catch (IOException | BackupException e) {
      failure.addSuppressed(e);
      return out.error(failure);
    }
  }

  static void printWarnings(List<String> warnings, Output out) {
    warnings.forEach(warning -> out.progress("Warning: " + warning));
  }

  static void closeQuietly(PhoenixConnection connection) {
    try {
      connection.close();
    } catch (SQLException e) {
      LOG.warn("Could not close the Phoenix connection", e);
    }
  }

  static PhoenixConnection connect(Configuration conf) throws SQLException {
    // force empty schema
    conf.set(QueryServices.SCHEMA_ATTRIB, "");
    PhoenixConnection connection = QueryUtil.getConnection(conf).unwrap(PhoenixConnection.class);
    connection.setSchema(null);
    return connection;
  }
}
