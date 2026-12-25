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
package run.ratchet.store.dto;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobExecutionType;

class JobCompletionPlanTest {
  @Test
  void attemptsFenceRequiresTheClaimOrTheWaitGeneration() {
    assertDoesNotThrow(() -> plan(JobStatus.RUNNING, 7L, 1, null));
    assertDoesNotThrow(() -> plan(JobStatus.WAITING, null, 1, 9));
    assertThrows(IllegalArgumentException.class, () -> plan(JobStatus.RUNNING, null, 1, null));
    assertThrows(IllegalArgumentException.class, () -> plan(JobStatus.WAITING, null, 1, null));
    assertThrows(IllegalArgumentException.class, () -> plan(JobStatus.RUNNING, 7L, 1, 9));
    assertThrows(IllegalArgumentException.class, () -> plan(JobStatus.WAITING, null, null, 9));
  }

  @Test
  void negativeDurationContributesNothingToBatch() {
    var plan = plan(JobStatus.RUNNING, 7L, 1, null, -5L);
    assertEquals(-5L, plan.durationMs());
    assertEquals(0L, plan.childRunTimeMs());
  }

  private JobCompletionPlan plan(
      JobStatus status, Long claim, Integer attempts, Integer waitVersion) {
    return plan(status, claim, attempts, waitVersion, null);
  }

  private JobCompletionPlan plan(
      JobStatus status, Long claim, Integer attempts, Integer waitVersion, Long duration) {
    return new JobCompletionPlan(
        UUID.randomUUID(),
        status,
        JobStatus.FAILED,
        null,
        null,
        null,
        1,
        null,
        null,
        duration,
        null,
        null,
        null,
        List.of(),
        claim,
        attempts,
        List.of(),
        null,
        waitVersion);
  }

  @Test
  void batchRequiresCompleteNonnegativeCountersWithoutOverflow() {
    assertThrows(
        IllegalArgumentException.class, () -> new JobCompletionPlan.BatchCompletion(2, 1, 0, 0L));
    assertThrows(
        IllegalArgumentException.class, () -> new JobCompletionPlan.BatchCompletion(-1, 0, 0, 0L));
    assertThrows(
        IllegalArgumentException.class, () -> new JobCompletionPlan.BatchCompletion(1, -1, 2, 0L));
    assertThrows(
        IllegalArgumentException.class, () -> new JobCompletionPlan.BatchCompletion(1, 2, -1, 0L));
    assertDoesNotThrow(
        () -> new JobCompletionPlan.BatchCompletion(Integer.MAX_VALUE, Integer.MAX_VALUE, 1, 0L));
  }

  @Test
  void dependencyRejectsMissingSnapshotIdentityOrUnsupportedMutation() {
    UUID id = UUID.randomUUID();
    assertThrows(
        NullPointerException.class,
        () -> transition(null, JobStatus.PENDING, JobStatus.PENDING, JobExecutionType.SINGLE));
    assertThrows(
        NullPointerException.class,
        () -> transition(id, null, JobStatus.PENDING, JobExecutionType.SINGLE));
    assertThrows(
        NullPointerException.class,
        () -> transition(id, JobStatus.PENDING, null, JobExecutionType.SINGLE));
    assertThrows(
        NullPointerException.class,
        () -> transition(id, JobStatus.PENDING, JobStatus.PENDING, null));
    assertThrows(
        IllegalArgumentException.class,
        () -> transition(id, JobStatus.PENDING, JobStatus.SUCCEEDED, JobExecutionType.SINGLE));
    assertThrows(
        IllegalArgumentException.class,
        () -> transition(id, JobStatus.PENDING, JobStatus.RUNNING, JobExecutionType.SINGLE));
  }

  @Test
  void liveDependencyCannotCarryCancellationError() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new JobCompletionPlan.DependencyTransition(
                UUID.randomUUID(),
                JobStatus.PENDING,
                1,
                null,
                JobStatus.PENDING,
                null,
                JobExecutionType.WORKFLOW_BRANCH,
                null,
                null,
                "missing condition"));
  }

  @Test
  void dependencyRejectsRecurringPendingTarget() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            transition(
                UUID.randomUUID(),
                JobStatus.PENDING,
                JobStatus.PENDING,
                JobExecutionType.RECURRING));
  }

  @Test
  void dependencyRejectsRecurringWaitingTarget() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            transition(
                UUID.randomUUID(),
                JobStatus.WAITING,
                JobStatus.WAITING,
                JobExecutionType.RECURRING));
  }

  @Test
  void dependencyAllowsWorkflowPromotionAndRecurringCancellationShape() {
    UUID id = UUID.randomUUID();
    assertDoesNotThrow(
        () ->
            transition(id, JobStatus.PENDING, JobStatus.PENDING, JobExecutionType.WORKFLOW_BRANCH));
    assertDoesNotThrow(
        () ->
            transition(id, JobStatus.WAITING, JobStatus.WAITING, JobExecutionType.WORKFLOW_BRANCH));
    assertDoesNotThrow(
        () -> transition(id, JobStatus.PENDING, JobStatus.CANCELED, JobExecutionType.RECURRING));
  }

  private JobCompletionPlan.DependencyTransition transition(
      UUID id, JobStatus expected, JobStatus target, JobExecutionType type) {
    return new JobCompletionPlan.DependencyTransition(id, expected, null, null, target, null, type);
  }
}
