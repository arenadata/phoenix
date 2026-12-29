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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.LockSupport;
import org.apache.phoenix.backup.restore.planner.RestorePhase;
import org.junit.function.ThrowingRunnable;

/** Used in tests for tricky cases */
public class RestoreHook implements RestoreListener {

  static final Action KILL = () -> {
    ((Worker) Thread.currentThread()).killed();
    while (true) {
      LockSupport.park();
    }
  };

  private final RestorePhase phase;
  private final SwitchStep step;
  private final String object;
  private final Action action;

  private boolean done;

  private RestoreHook(RestorePhase phase, SwitchStep step, String object, Action action) {
    this.phase = phase;
    this.step = step;
    this.object = object;
    this.action = action;
  }

  public static RestoreHook before(RestorePhase phase, Action action) {
    return new RestoreHook(phase, null, null, action);
  }

  public static RestoreHook before(SwitchStep step, Action action) {
    return new RestoreHook(null, step, null, action);
  }

  static RestoreHook before(SwitchStep step, String object, Action action) {
    return new RestoreHook(null, step, object, action);
  }

  /** Runs a restore in its own thread until {@link #KILL} stops it. Fails if it ends before */
  static void runUntilKilled(ThrowingRunnable restore) throws InterruptedException {
    Worker worker = new Worker(restore);
    worker.start();
    worker.stopped.await();
    if (!worker.isKilled) {
      throw new AssertionError("the restore ended before it was killed", worker.failure);
    }
  }

  @Override
  public void beforePhase(RestorePhase current) {
    if (current == phase) {
      run();
    }
  }

  @Override
  public void beforeSwitch(SwitchStep current, String name) {
    if (!done && current == step && (object == null || object.equals(name))) {
      done = true;
      run();
    }
  }

  private void run() {
    try {
      action.run();
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  public interface Action {
    void run() throws Exception;
  }

  private static final class Worker extends Thread {

    private final CountDownLatch stopped = new CountDownLatch(1);
    private final ThrowingRunnable restore;
    private boolean isKilled;
    private Throwable failure;

    private Worker(ThrowingRunnable restore) {
      this.restore = restore;
      setDaemon(true);
    }

    @Override
    public void run() {
      try {
        restore.run();
      } catch (Throwable e) {
        failure = e;
      }
      stopped.countDown();
    }

    private void killed() {
      isKilled = true;
      stopped.countDown();
    }
  }
}
