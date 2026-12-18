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
package org.apache.phoenix.backup.model;

import java.util.Objects;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.util.SchemaUtil;

public final class ObjectRef {

  private final String tenantId;
  private final String schema;
  private final String name;

  private ObjectRef(String tenantId, String schema, String name) {
    this.tenantId = emptyToNull(tenantId);
    this.schema = emptyToNull(schema);
    this.name = Objects.requireNonNull(name, "name");
  }

  /**
   * The full name as Phoenix normalizes it. Reject quoted name with dot, e.g. "A.B": Phoenix
   * would read it as schema A and table B.
   */
  public static String normalizeFullName(String fullName) throws BackupException {
    boolean quoted = false;
    for (char c : fullName.toCharArray()) {
      if (c == '"') {
        quoted = !quoted;
      } else if (c == '.' && quoted) {
        throw new BackupException(BackupErrorCode.USAGE, fullName,
          "quoted name with dot is not supported: " + fullName,
          "use table or index name without dot");
      }
    }
    return SchemaUtil.normalizeFullTableName(fullName);
  }

  public static ObjectRef of(String tenantId, String schema, String name) {
    return new ObjectRef(tenantId, schema, name);
  }

  public String getTenantId() {
    return tenantId;
  }

  public String getSchema() {
    return schema;
  }

  public String getName() {
    return name;
  }

  public String getFullName() {
    return SchemaUtil.getTableName(schema, name);
  }

  public byte[] catalogKey() {
    return SchemaUtil.getTableKey(tenantId, schema, name);
  }

  private static String emptyToNull(String s) {
    return s == null || s.isEmpty() ? null : s;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ObjectRef)) {
      return false;
    }
    ObjectRef other = (ObjectRef) o;
    return Objects.equals(tenantId, other.tenantId) && Objects.equals(schema, other.schema)
      && name.equals(other.name);
  }

  @Override
  public int hashCode() {
    return Objects.hash(tenantId, schema, name);
  }

  @Override
  public String toString() {
    return tenantId == null ? getFullName() : tenantId + ":" + getFullName();
  }
}
