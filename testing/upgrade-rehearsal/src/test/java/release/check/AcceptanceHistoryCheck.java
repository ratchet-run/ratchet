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
package release.check;

import static release.check.AdditionalFixture.GPU_NODE;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import run.ratchet.api.ExecutionHistorySummary;

/** Deterministic checks for history visibility after the terminal job commit. */
public final class AcceptanceHistoryCheck {
  private static final UUID JOB = new UUID(0, 1);

  public static void main(String[] args) {
    var running = attempt(GPU_NODE, null, false);
    var success = attempt(GPU_NODE, Instant.EPOCH, true);
    if (visible(List.of()) || visible(List.of(running)) || !visible(List.of(success))) {
      throw new AssertionError(
          "Expected polling to continue until the successful history is visible");
    }
    rejects(List.of(running, success));
    rejects(List.of(attempt(GPU_NODE, Instant.EPOCH, false)));
    rejects(List.of(attempt("other-node", null, false)));
    rejects(List.of(attempt("other-node", Instant.EPOCH, true)));
  }

  private static boolean visible(List<ExecutionHistorySummary> history) {
    return AcceptanceRuntime.successfulHistory(JOB, history);
  }

  private static void rejects(List<ExecutionHistorySummary> history) {
    try {
      visible(history);
    } catch (IllegalStateException expected) {
      return;
    }
    throw new AssertionError("Expected immediate rejection of " + history);
  }

  private static ExecutionHistorySummary attempt(String node, Instant end, boolean success) {
    return new ExecutionHistorySummary(
        new UUID(0, 2), JOB, 1, node, Instant.EPOCH, end, null, success, null, null);
  }
}
