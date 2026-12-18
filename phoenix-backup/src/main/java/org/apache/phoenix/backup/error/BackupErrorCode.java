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
package org.apache.phoenix.backup.error;

public enum BackupErrorCode {
  /** Bad command line or request */
  USAGE(1),
  /** The object can't be backed up or cloned */
  UNSUPPORTED_OBJECT(2),
  /** The cluster or object is not in a state the operation needs. */
  PRECONDITION_FAILED(2),
  /** DDL changed an object while it was being backed up, on every attempt. */
  DDL_DURING_BACKUP(2),
  /** A target object or HBase table already exists. */
  CONFLICT(3),
  PERMISSION_DENIED(4),
  /** The backup was made with a different format or catalog version. */
  INCOMPATIBLE_VERSION(5),
  BACKUP_NOT_FOUND(6),
  BACKUP_CORRUPT(6),
  /** The clone was created but its data or indexes don't match the backup. */
  VERIFICATION_FAILED(7),
  /** The operation failed and its rollback did not complete: something was left behind. */
  PARTIAL(8),
  INTERNAL(9);

  private final int exitCode;

  BackupErrorCode(int exitCode) {
    this.exitCode = exitCode;
  }

  public int exitCode() {
    return exitCode;
  }
}
