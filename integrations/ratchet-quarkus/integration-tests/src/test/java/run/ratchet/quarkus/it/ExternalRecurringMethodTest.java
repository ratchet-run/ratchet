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
package run.ratchet.quarkus.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.recurring.ExternalJobs;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;

/** Recurring methods on classes and interfaces run in application beans that nothing injects. */
@QuarkusTest
@QuarkusTestResource(RatchetDatabaseTestResource.class)
@TestProfile(ExternalRecurringMethodTest.ExternalProfile.class)
class ExternalRecurringMethodTest {
  @Inject RecurringJobStore store;

  @Test
  void uninjectedBeansAreRegisteredAndExecuted() {
    Set<String> ids =
        store.listAll().stream()
            .map(RecurringJobDefinition::businessKey)
            .collect(Collectors.toSet());
    assertTrue(
        ids.containsAll(
            Set.of(
                "it-external-class",
                "it-external-abstract",
                "it-external-default",
                "it-external-replaced",
                "it-external-resource")),
        () -> "Registered ids: " + ids);
    assertEquals(
        "it-external",
        store.findRecurringByBusinessKey("it-external-resource").orElseThrow().resourceName());

    Awaitility.await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () ->
                assertEquals(
                    Set.of("class", "abstract", "default", "replacement", "resource"),
                    ExternalJobs.executed()));
  }

  public static class ExternalProfile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(ExternalJobs.ENABLED, "true");
    }
  }
}
