/*
 * Copyright 2026 Ratchet Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package run.ratchet.ri.core;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.jboss.logging.Logger;

/** Keeps a streaming submission leased until its final write. */
public final class SubmissionLease implements AutoCloseable {
  static final Duration TTL = Duration.ofMinutes(5);
  private static final Logger log = Logger.getLogger(SubmissionLease.class);

  private final SingletonLease lease;
  private final ScheduledFuture<?> renewal;

  SubmissionLease(UUID batchId, SingletonLease lease, ScheduledExecutorService executor) {
    this.lease = lease;
    try {
      renewal = executor.scheduleWithFixedDelay(() -> renew(batchId), 100, 100, TimeUnit.SECONDS);
    } catch (RuntimeException | Error failure) {
      lease.close();
      throw failure;
    }
  }

  private void renew(UUID batchId) {
    Throwable failure = null;
    try {
      if (lease.reacquire(TTL)) return;
    } catch (RuntimeException | Error ex) {
      // An escaped error would end the renewals, and recovery would cancel a live submission.
      failure = ex;
    }
    log.warnf(
        failure,
        "Could not renew submission lease for batch %s. Another node may cancel the batch.",
        batchId);
  }

  @Override
  public void close() {
    try {
      renewal.cancel(false);
    } finally {
      lease.close();
    }
  }
}
