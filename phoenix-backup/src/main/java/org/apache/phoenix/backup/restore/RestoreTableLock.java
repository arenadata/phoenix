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

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.util.Bytes;

/**
 * Keeps an HBase table read-only while it is being restored or cloned. The mark with the token of
 * the restore or clone is in the table descriptor, together with the settings to put back on
 * release. So a later resume recognizes its own tables, and other commands see that the table isn't
 * ready.
 */
public class RestoreTableLock {

  private static final byte[] RESTORE_OWNER = Bytes.toBytes("phoenix.restore.readonly.owner");
  private static final String ORIGINAL_PREFIX = "phoenix.restore.original.";
  private static final List<String> LOCKED_SETTINGS =
    Collections.unmodifiableList(Arrays.asList(TableDescriptorBuilder.READONLY,
      TableDescriptorBuilder.SPLIT_ENABLED, TableDescriptorBuilder.MERGE_ENABLED));

  private final Admin admin;
  private final String token;

  RestoreTableLock(Admin admin, String token) {
    this.admin = admin;
    this.token = token;
  }

  public static boolean isBeingRestored(TableDescriptor table) {
    return table.getValue(RESTORE_OWNER) != null;
  }

  /**
   * Makes the table read-only until release, and keeps HBase from splitting or merging its regions.
   * The region names are how the restore recognizes the table it created.
   */
  void lockTable(TableName table) throws IOException {
    TableDescriptor descriptor = admin.getDescriptor(table);
    if (isBeingRestored(descriptor)) {
      if (!isLocked(table)) {
        throw new IOException("HBase table " + table + " belongs to another restore");
      }
      setReadOnly(descriptor, true);
      return;
    }
    TableDescriptorBuilder locked = TableDescriptorBuilder.newBuilder(descriptor);
    for (String setting : LOCKED_SETTINGS) {
      String original = descriptor.getValue(setting);
      if (original != null) {
        locked.setValue(ORIGINAL_PREFIX + setting, original);
      }
    }
    admin.modifyTable(locked.setReadOnly(true).setSplitEnabled(false).setMergeEnabled(false)
      .setValue(RESTORE_OWNER, Bytes.toBytes(token)).build());
  }

  void allowWrites(TableName table) throws IOException {
    setReadOnly(admin.getDescriptor(table), false);
  }

  boolean isLocked(TableName table) throws IOException {
    return Arrays.equals(admin.getDescriptor(table).getValue(RESTORE_OWNER), Bytes.toBytes(token));
  }

  boolean isLockedByAnother(TableName table) throws IOException {
    byte[] owner = admin.getDescriptor(table).getValue(RESTORE_OWNER);
    return owner != null && !Arrays.equals(owner, Bytes.toBytes(token));
  }

  /**
   * Allows writes again at the end of a restore or a rollback. Skips tables that are gone or
   * already unlocked: an earlier attempt may have unlocked them, and users may have changed them
   * since then.
   * @param names     HBase tables of the restored table and its indexes
   * @param mainTable the one of them that isn't an index. It's unlocked last, because each write to
   *                  it also goes to the indexes. Null if there was no table before the restore
   */
  void unlockTables(Collection<String> names, @Nullable String mainTable) throws IOException {
    for (String name : names) {
      if (!name.equals(mainTable)) {
        unlockTable(TableName.valueOf(name));
      }
    }
    if (mainTable != null) {
      unlockTable(TableName.valueOf(mainTable));
    }
  }

  void unlockTable(TableName table) throws IOException {
    if (!admin.tableExists(table)) {
      return;
    }
    if (!isLocked(table)) {
      return;
    }
    TableDescriptor descriptor = admin.getDescriptor(table);
    TableDescriptorBuilder released =
      TableDescriptorBuilder.newBuilder(descriptor).removeValue(RESTORE_OWNER);
    for (String setting : LOCKED_SETTINGS) {
      String original = descriptor.getValue(ORIGINAL_PREFIX + setting);
      if (original == null) {
        released.removeValue(setting);
      } else {
        released.setValue(setting, original).removeValue(ORIGINAL_PREFIX + setting);
      }
    }
    admin.modifyTable(released.build());
  }

  private void setReadOnly(TableDescriptor descriptor, boolean isReadOnly) throws IOException {
    if (descriptor.isReadOnly() != isReadOnly) {
      admin.modifyTable(
          TableDescriptorBuilder.newBuilder(descriptor).setReadOnly(isReadOnly).build());
    }
  }
}
