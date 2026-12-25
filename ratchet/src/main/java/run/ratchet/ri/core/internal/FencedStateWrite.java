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
package run.ratchet.ri.core.internal;

import run.ratchet.api.Nullable;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStateStore.StateWriteResult;

/** Tracks one namespace under the writer's I/O lock. */
final class FencedStateWrite {
  private final Attempt attempt;
  private final String namespace;
  @Nullable Integer knownVersion;
  private @Nullable Integer uncertainVersion;

  FencedStateWrite(Attempt attempt, String namespace) {
    this.attempt = attempt;
    this.namespace = namespace;
  }

  StateWriteResult write(JobStateStore store, String json) {
    for (int i = 0; i < 5; i++) {
      if (knownVersion == null) {
        var state = store.getState(attempt.jobId(), namespace);
        if (state.isPresent()) {
          knownVersion = state.get().version();
          // A failed call may have committed before its reply was lost.
          if (knownVersion.equals(uncertainVersion) && json.equals(state.get().json())) {
            uncertainVersion = null;
            return StateWriteResult.UPDATED;
          }
        }
      }
      int next = knownVersion == null ? 0 : knownVersion + 1;
      StateWriteResult result;
      try {
        result =
            knownVersion == null
                ? store.initState(attempt.jobId(), namespace, json, attempt.claimSeq())
                : store.updateState(
                    attempt.jobId(), namespace, json, knownVersion, attempt.claimSeq());
      } catch (RuntimeException | Error failure) {
        uncertainVersion = next;
        throw failure;
      }
      if (result == StateWriteResult.VERSION_CONFLICT) {
        knownVersion = null;
        continue;
      }
      uncertainVersion = null;
      if (result == StateWriteResult.UPDATED) knownVersion = next;
      return result;
    }
    throw new IllegalStateException(
        namespace + " version conflicts exhausted for job " + attempt.jobId());
  }
}
