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

import org.apache.phoenix.thirdparty.com.google.common.base.MoreObjects;

public class BackupException extends Exception {

  private final BackupErrorCode code;
  private final String objectName;
  private final String reason;
  private final String nextStep;

  public BackupException(BackupErrorCode code, String objectName, String message, String nextStep) {
    this(code, objectName, message, nextStep, null);
  }

  public BackupException(BackupErrorCode code, String objectName, String message, String nextStep,
    Throwable cause) {
    super(format(code, objectName, message, nextStep), cause);
    this.code = code;
    this.objectName = objectName;
    this.reason = message;
    this.nextStep = nextStep;
  }

  public static BackupException conflictError(String objectName, String message, String nextStep) {
    return new BackupException(BackupErrorCode.CONFLICT, objectName, message, nextStep);
  }

  public static BackupException corruptError(String objectName, String message) {
    return corruptError(objectName, message, null);
  }

  public static BackupException corruptError(String objectName, String message, Throwable cause) {
    return new BackupException(BackupErrorCode.BACKUP_CORRUPT, objectName, message,
      "use another backup", cause);
  }

  public static BackupException preconditionError(String objectName, String message,
    String nextStep) {
    return new BackupException(BackupErrorCode.PRECONDITION_FAILED, objectName, message, nextStep);
  }

  public static BackupException internalError(String objectName, String message, String nextStep,
    Throwable cause) {
    return new BackupException(BackupErrorCode.INTERNAL, objectName, message, nextStep, cause);
  }

  public static BackupException permissionDenied(String objectName, String what, Throwable cause,
    String nextStep) {
    String reason = stripStackTrace(cause.getMessage());
    return new BackupException(BackupErrorCode.PERMISSION_DENIED, objectName,
      reason == null ? what : what + ": " + reason, nextStep, cause);
  }

  public static String messageOf(Throwable failure) {
    return failure instanceof Error ? failure.toString() : failure.getMessage();
  }

  private static String stripStackTrace(String message) {
    return message == null ? null : message.split("\n", 2)[0];
  }

  public BackupErrorCode getCode() {
    return code;
  }

  public String getObjectName() {
    return objectName;
  }

  public String getReason() {
    return reason;
  }

  public String getNextStep() {
    return nextStep;
  }

  private static String format(BackupErrorCode code, String objectName, String message,
    String nextStep) {
    StringBuilder sb = new StringBuilder(code.name()).append(": ");
    if (objectName != null) {
      sb.append(objectName).append(": ");
    }
    String text = MoreObjects.firstNonNull(message, "").trim();
    while (text.endsWith(".")) {
      text = text.substring(0, text.length() - 1);
    }
    sb.append(text).append('.');
    if (nextStep != null) {
      sb.append(" Next: ").append(nextStep);
    }
    return sb.toString();
  }
}
