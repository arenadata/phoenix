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
package org.apache.phoenix.backup.it;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.phoenix.util.SchemaUtil;

public class BackupFixtures {

  private static final String COLUMNS = "ID BIGINT NOT NULL PRIMARY KEY, NAME VARCHAR, "
    + "CUSTOMER VARCHAR, AMOUNT DECIMAL(12,2), STATUS VARCHAR, CREATED DATE, TMP VARCHAR";
  private static final String SELECT_COLUMNS = "ID, NAME, CUSTOMER, AMOUNT, STATUS, CREATED, NOTE";
  private static final LocalDate FIRST_DAY = LocalDate.of(2026, 1, 1);
  private static final BigDecimal AMOUNT_STEP = new BigDecimal("10.5");
  private static final int COMMIT_BATCH = 1000;

  private BackupFixtures() {
  }

  public static void createTable(Connection conn, String fullName, int rows) throws SQLException {
    createSchema(conn, fullName, "");
    loadRows(conn, fullName, rows);
  }

  public static List<String> createTableWithAllIndexes(Connection c, String fullName, int rows)
    throws SQLException {
    createSchema(c, fullName, "");
    String table = SchemaUtil.getTableNameFromFullName(fullName);
    String g = table + "_IDX_G";
    String u = table + "_IDX_U";
    String p = table + "_IDX_P";
    String l = table + "_IDX_L";
    execute(c, "CREATE INDEX " + g + " ON " + fullName + " (CUSTOMER) INCLUDE (AMOUNT)");
    execute(c, "CREATE UNCOVERED INDEX " + u + " ON " + fullName + " (STATUS)");
    execute(c,
      "CREATE INDEX " + p + " ON " + fullName + " (AMOUNT) INCLUDE (NAME) WHERE AMOUNT > 100");
    execute(c, "CREATE LOCAL INDEX " + l + " ON " + fullName + " (NAME)");
    loadRows(c, fullName, rows);
    return Arrays.asList(sibling(fullName, g), sibling(fullName, u), sibling(fullName, p),
      sibling(fullName, l));
  }

  public static void createSaltedTableWithIndex(Connection c, String fullName, int rows)
    throws SQLException {
    createSchema(c, fullName, " SALT_BUCKETS=4");
    String prefix = SchemaUtil.getTableNameFromFullName(fullName) + "_IDX_G";
    execute(c, "CREATE INDEX " + prefix + " ON " + fullName + " (CUSTOMER) INCLUDE (AMOUNT)");
    loadRows(c, fullName, rows);
  }

  public static List<List<Object>> readAll(Connection connection, String fullName)
    throws SQLException {
    List<List<Object>> rows = new ArrayList<>();
    try (Statement stmt = connection.createStatement(); ResultSet rs = stmt.executeQuery(
      "SELECT /*+ NO_INDEX */ " + SELECT_COLUMNS + " FROM " + fullName + " ORDER BY ID")) {
      int columns = rs.getMetaData().getColumnCount();
      while (rs.next()) {
        List<Object> row = new ArrayList<>(columns);
        for (int c = 1; c <= columns; c++) {
          row.add(rs.getObject(c));
        }
        rows.add(row);
      }
    }
    return rows;
  }

  private static void createSchema(Connection connection, String fullName, String tableOptions)
    throws SQLException {
    execute(connection, "CREATE TABLE " + fullName + " (" + COLUMNS + ")" + tableOptions);
    execute(connection, "ALTER TABLE " + fullName + " DROP COLUMN TMP");
    execute(connection, "ALTER TABLE " + fullName + " ADD NOTE VARCHAR");
  }

  private static void loadRows(Connection connection, String fullName, int rows)
    throws SQLException {
    addRows(connection, fullName, 1, rows);
  }

  public static void addRows(Connection connection, String fullName, int first, int count)
    throws SQLException {
    boolean autoCommit = connection.getAutoCommit();
    connection.setAutoCommit(false);
    try (PreparedStatement ps = connection.prepareStatement(
      "UPSERT INTO " + fullName + " (" + SELECT_COLUMNS + ") VALUES (?, ?, ?, ?, ?, ?, ?)")) {
      for (int i = first; i < first + count; i++) {
        ps.setLong(1, i);
        ps.setString(2, "n" + i);
        ps.setString(3, "c" + (i % 10));
        ps.setBigDecimal(4, BigDecimal.valueOf(i).multiply(AMOUNT_STEP).setScale(2));
        ps.setString(5, i % 2 == 0 ? "NEW" : "DONE");
        ps.setDate(6,
          new Date(FIRST_DAY.plusDays(i).atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli()));
        ps.setString(7, i % 5 == 0 ? "note" : null);
        ps.executeUpdate();
        if (i % COMMIT_BATCH == 0) {
          connection.commit();
        }
      }
      connection.commit();
    } finally {
      connection.setAutoCommit(autoCommit);
    }
  }

  private static String sibling(String fullName, String name) {
    return SchemaUtil.getTableName(SchemaUtil.getSchemaNameFromFullName(fullName), name);
  }

  private static void execute(Connection connection, String sql) throws SQLException {
    try (Statement stmt = connection.createStatement()) {
      stmt.execute(sql);
    }
  }
}
