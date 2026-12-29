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
package org.apache.phoenix.backup.restore.planner;

public enum RestorePhase {
  /** Import exported snapshots and check that all of them are readable. The table stays online */
  PREPARE,
  /** Take the table offline and save it in the safety backup. Skipped if there is no table */
  SAFETY_BACKUP,
  /** Put the backup in place of the table. The first phase that changes it */
  SWITCH,
  /** Check the table while it is read-only, and rebuild an index that doesn't match it */
  VERIFY,
  /** Allow writes, then delete imported snapshots */
  RELEASE
}
