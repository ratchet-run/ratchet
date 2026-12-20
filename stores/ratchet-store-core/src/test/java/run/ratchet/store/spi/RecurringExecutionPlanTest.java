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
package run.ratchet.store.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;

class RecurringExecutionPlanTest {

  private static final UUID SCHEDULE = new UUID(0L, 1L);

  @Test
  void aScheduleThatSkipsCannotPlanTwoRuns() {
    assertThrows(
        IllegalArgumentException.class, () -> plan(RecurringOverlapPolicy.SKIP, run(), run()));
    assertEquals(2, plan(RecurringOverlapPolicy.ALLOW, run(), run()).children().size());
  }

  @Test
  void onlyARunOfAScheduleThatSkipsDependsOnEarlierRuns() {
    assertTrue(plan(RecurringOverlapPolicy.SKIP, run()).skipsWhileRunActive());
    assertFalse(plan(RecurringOverlapPolicy.SKIP).skipsWhileRunActive());
    assertFalse(plan(RecurringOverlapPolicy.ALLOW, run()).skipsWhileRunActive());
  }

  private static JobEntity run() {
    JobEntity run = new JobEntity();
    run.setRecurringMasterId(SCHEDULE);
    return run;
  }

  private static RecurringExecutionPlan plan(RecurringOverlapPolicy policy, JobEntity... runs) {
    var definition =
        new RecurringJobDefinition(
            SCHEDULE,
            "0 * * * * ?",
            "UTC",
            Instant.EPOCH,
            false,
            null,
            2,
            0,
            BackoffPolicy.NONE,
            0,
            0,
            new JobPayload("Example", "run", "()V", false, List.of(), null),
            null,
            null,
            null,
            null,
            null,
            Instant.EPOCH,
            null,
            false,
            RecurringMisfirePolicy.defaults(),
            policy);
    return new RecurringExecutionPlan(
        new RecurringClaim(definition, null), List.of(runs), Instant.EPOCH.plusSeconds(60));
  }
}
