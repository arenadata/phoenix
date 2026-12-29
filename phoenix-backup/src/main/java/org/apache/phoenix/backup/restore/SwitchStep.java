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

/**
 * One operation of {@link TableSwitcher}. If the process dies before or after it, repeat them all
 */
public enum SwitchStep {
  /** Turn an HBase table off */
  DISABLE,
  /** Remove the table and its indexes from Phoenix, the HBase tables stay */
  REMOVE_DEFINITION,
  /** Put a snapshot into an HBase table, or create the table from it */
  RESTORE_DATA,
  /** Delete an HBase table that the saved table doesn't have */
  DELETE_TABLE,
  /** Register the table or an index in Phoenix */
  REGISTER,
  /** Make sure that a new local index can't get an ID that was already used */
  ADVANCE_SEQUENCE,
  /** Turn an HBase table on, read-only */
  OPEN
}
