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
package org.apache.phoenix.backup.journal;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.journal.model.RestoreState;
import org.apache.phoenix.backup.journal.model.RollbackState;
import org.apache.phoenix.backup.journal.model.StepProgress;
import org.apache.phoenix.backup.journal.model.VerificationResult;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.apache.phoenix.backup.restore.planner.RestorePlan;
import org.apache.phoenix.backup.restore.planner.RestoreStep;
import org.apache.phoenix.backup.storage.BackupIds;

/**
 * Saved progress of one restore, kept as a JSON file next to the backup. If the restore stops, a
 * new process reads here what was planned, which phases are finished and where the safety backup
 * is.
 * <p>
 * Only {@link RestoreSession} changes it, and saves it before and after each step.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonAutoDetect(fieldVisibility = Visibility.ANY, getterVisibility = Visibility.NONE,
    isGetterVisibility = Visibility.NONE)
public class RestoreJournal {

  static final int VERSION = 1;

  private int version;
  private String operationId;
  private String owner;
  private String token;
  private String root;
  private String createdAt;
  private String updatedAt;

  private String backupId;
  private String table;
  private RestorePlan plan;

  private RestoreState state;
  private boolean reverted;
  private List<JournalStep> steps;
  private Set<String> rebuiltIndexes = new TreeSet<>();
  private Map<String, Long> counters = new TreeMap<>();
  private boolean phoenixDefRemovalStarted;
  private String safetyBackupId;
  private String safetyChecksum;
  private VerificationResult verification;

  private RollbackState rollback;
  private VerificationResult rollbackVerification;
  private String rollbackError;

  private BackupErrorCode failureCode;
  private String errorCode;
  private String error;
  private String nextStep;

  static RestoreJournal create(String id, String root, String owner, RestorePlan plan) {
    RestoreJournal journal = new RestoreJournal();
    journal.version = VERSION;
    journal.operationId = id;
    journal.backupId = plan.getBackupId();
    journal.table = plan.getTable();
    journal.root = root;
    journal.owner = owner;
    journal.token = UUID.randomUUID().toString();
    journal.createdAt = Instant.now().toString();
    journal.updatedAt = journal.createdAt;
    journal.state = RestoreState.RUNNING;
    journal.plan = plan;
    journal.steps = new ArrayList<>();
    for (RestoreStep action : plan.getActions()) {
      journal.steps.add(JournalStep.pending(action));
    }
    return journal;
  }

  /** First unfinished step, or null if all are done */
  public JournalStep current() {
    return steps.stream().filter(step -> step.getProgress() != StepProgress.DONE).findFirst()
      .orElse(null);
  }

  /** Last finished step, or null if none is done */
  public JournalStep lastCompleted() {
    JournalStep current = current();
    int completed = current == null ? steps.size() : steps.indexOf(current);
    return completed == 0 ? null : steps.get(completed - 1);
  }

  public boolean isStarted() {
    return steps.stream().anyMatch(step -> step.getProgress() != StepProgress.PENDING);
  }

  public boolean isStarted(RestorePhase phase) {
    return steps.stream()
      .anyMatch(step -> step.getPhase() == phase && step.getProgress() != StepProgress.PENDING);
  }

  public String resumeCommand() {
    return "phoenix-backup resume --root " + root + " --operation " + operationId;
  }

  public boolean isRollbackRequired() {
    return !isFinished() && (state == RestoreState.FAILED || rollback != null);
  }

  boolean isFinished() {
    return state == RestoreState.COMPLETE || reverted;
  }

  /** False if the file was damaged, edited by hand or copied from another restore */
  boolean valid(String expectedOperationId, String expectedBackupId) {
    return version == VERSION && hasRequiredFields() && operationId.equals(expectedOperationId)
      && backupId.equals(expectedBackupId) && matchesPlan() && stepsAreInOrder() && hasValidState();
  }

  private boolean hasRequiredFields() {
    Stream<Object> required = Stream.of(operationId, backupId, state, root, owner, createdAt,
      updatedAt, table, plan, steps);
    return BackupIds.isSafeId(token) && required.allMatch(Objects::nonNull);
  }

  private boolean matchesPlan() {
    return table.equals(plan.getTable()) && backupId.equals(plan.getBackupId())
      && plan.getClusterId() != null && plan.getPhoenixStates().get(table) != null
      && !steps.isEmpty() && steps.size() == plan.getActions().size();
  }

  /** Steps are the ones from the plan, and they ran one after another */
  private boolean stepsAreInOrder() {
    boolean pending = false;
    for (int i = 0; i < steps.size(); i++) {
      JournalStep step = steps.get(i);
      RestoreStep action = plan.getActions().get(i);
      if (
        step == null || action == null || step.getPhase() == null || step.getProgress() == null
          || step.getPhase() != action.getPhase()
          || (pending && step.getProgress() != StepProgress.PENDING)
      ) {
        return false;
      }
      pending = step.getProgress() != StepProgress.DONE;
    }
    return true;
  }

  private boolean hasValidState() {
    // Only a failed restore can be reverted, and only a complete one has no steps left
    if (reverted && state != RestoreState.FAILED) {
      return false;
    }
    boolean allDone = current() == null;
    return allDone == (state == RestoreState.COMPLETE);
  }

  void touch() {
    updatedAt = Instant.now().toString();
  }

  void recordSafetyBackup(String id, String manifestChecksum) {
    safetyBackupId = id;
    safetyChecksum = manifestChecksum;
  }

  void recordVerification(VerificationResult result) {
    verification = result;
  }

  void recordRebuild(String hbaseTable) {
    rebuiltIndexes.add(hbaseTable);
  }

  void recordPhoenixDefRemoval(Map<String, Long> current) {
    phoenixDefRemovalStarted = true;
    current.forEach((key, counter) -> counters.merge(key, counter, Math::max));
  }

  public boolean isPhoenixDefRemovalStarted() {
    return phoenixDefRemovalStarted;
  }

  void clearRebuiltIndexes() {
    rebuiltIndexes.clear();
  }

  void recordRollback(RollbackState rollbackState, String failure) {
    rollback = rollbackState;
    rollbackError = failure;
  }

  void recordRollbackVerification(VerificationResult result) {
    rollbackVerification = result;
  }

  void recordError(BackupException failure) {
    errorCode = failure.getCode().name();
    error = failure.getMessage();
    nextStep = failure.getNextStep();
  }

  void recordFailureCode(BackupErrorCode code) {
    failureCode = code;
  }

  /** Keeps the error that stopped the restore, if one was recorded */
  void recordReason(String reason) {
    if (error == null) {
      error = reason;
    }
  }

  void recordNextStep(String next) {
    nextStep = next;
  }

  void setState(RestoreState state) {
    this.state = state;
  }

  void setReverted(boolean reverted) {
    this.reverted = reverted;
  }

  public String getOperationId() {
    return operationId;
  }

  public String getBackupId() {
    return backupId;
  }

  public String getTable() {
    return table;
  }

  public String getOwner() {
    return owner;
  }

  public String getToken() {
    return token;
  }

  public String getRoot() {
    return root;
  }

  public String getCreatedAt() {
    return createdAt;
  }

  public String getUpdatedAt() {
    return updatedAt;
  }

  public RestoreState getState() {
    return state;
  }

  /** The restore failed, but its table is as it was before */
  public boolean isReverted() {
    return reverted;
  }

  public RestorePlan getPlan() {
    return plan;
  }

  public boolean isPreviouslyAbsent() {
    return !plan.getPhoenixStates().get(table).isPresent();
  }

  public String getSafetyBackupId() {
    return safetyBackupId;
  }

  /** Checksum of the manifest of the safety backup */
  public String getSafetyChecksum() {
    return safetyChecksum;
  }

  public VerificationResult getVerification() {
    return verification;
  }

  public RollbackState getRollback() {
    return rollback;
  }

  /** Saved before the tables accept writes again. After that nothing may replace their data */
  public VerificationResult getRollbackVerification() {
    return rollbackVerification;
  }

  public String getRollbackError() {
    return rollbackError;
  }

  /**
   * Why the restore failed, or null if it was stopped. {@link #getErrorCode} can be PARTIAL
   * instead, if the rollback failed too.
   */
  public BackupErrorCode getFailureCode() {
    return failureCode;
  }

  public String getErrorCode() {
    return errorCode;
  }

  public String getError() {
    return error;
  }

  public String getNextStep() {
    return nextStep;
  }

  /** HBase tables of the indexes rebuilt from the table. They no longer match their snapshots */
  public Set<String> getRebuiltIndexes() {
    return Collections.unmodifiableSet(rebuiltIndexes);
  }

  /**
   * Highest version and column counters that the table and its indexes have had, by the key of the
   * catalog row. The next definition must continue from them.
   */
  public Map<String, Long> getCounters() {
    return Collections.unmodifiableMap(counters);
  }

  public List<JournalStep> getSteps() {
    return Collections.unmodifiableList(steps);
  }
}
