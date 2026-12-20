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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.RecordComponent;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.JobPayload;

class RecurringJobDefinitionTest {
  @Test
  void sameTemplateComparesOnlyRegistrationFields() throws ReflectiveOperationException {
    var ignored = Set.of("id", "nextFire", "paused", "pausedAt", "createdAt", "callerPrincipal");
    var payload = new JobPayload("Task", "run", "()V", true, List.of(), null);
    var original =
        new RecurringJobDefinition(
            UUID.randomUUID(),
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
            payload,
            null,
            null,
            null,
            null,
            null,
            Instant.EPOCH,
            null,
            false,
            RecurringMisfirePolicy.skip(),
            RecurringOverlapPolicy.ALLOW);
    var components = RecurringJobDefinition.class.getRecordComponents();
    var constructor =
        RecurringJobDefinition.class.getConstructor(
            Arrays.stream(components).map(RecordComponent::getType).toArray(Class<?>[]::new));
    Object[] values = new Object[components.length];
    for (int i = 0; i < components.length; i++) {
      values[i] = components[i].getAccessor().invoke(original);
    }
    assertTrue(original.sameTemplate(constructor.newInstance(values)));
    for (int i = 0; i < components.length; i++) {
      String name = components[i].getName();
      Object[] changed = values.clone();
      changed[i] =
          switch (name) {
            case "id" -> UUID.randomUUID();
            case "nextFire", "pausedAt", "createdAt" -> Instant.EPOCH.plusSeconds(1);
            case "paused", "encryptedPayload" -> true;
            case "priority", "maxRetries", "backoffParamMs", "timeoutSec" -> 1;
            case "backoffPolicy" -> BackoffPolicy.FIXED;
            case "payload" -> new JobPayload("OtherTask", "run", "()V", true, List.of(), null);
            case "onSuccessPayload", "onFailurePayload" -> payload;
            case "misfirePolicy" -> RecurringMisfirePolicy.fireOnce();
            case "overlapPolicy" -> RecurringOverlapPolicy.SKIP;
            case "cronExpr",
                "zoneId",
                "businessKey",
                "resourceName",
                "executionTarget",
                "callerPrincipal" ->
                "changed";
            default -> throw new AssertionError(name);
          };
      assertEquals(
          ignored.contains(name), original.sameTemplate(constructor.newInstance(changed)), name);
    }
  }
}
