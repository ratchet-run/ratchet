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
package run.ratchet.testsuite.startup;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static run.ratchet.testsuite.startup.WildFlyEarStartupFailureIT.assertSharedFailure;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class WildFlyStartupFailureTest {
  private static final String MARKER = FailingStartHook.marker("test");
  private static final String EVENT = "jboss.deployment.unit.app.WeldEndInitService";
  private static final String WEB =
      "org.wildfly.undertow.deployment.default-server.default-host./app";

  @Test
  void eitherServiceCanFailFirst() {
    String cause = MARKER + UUID.randomUUID();
    assertSharedFailure(report(EVENT, cause, WEB, cause), MARKER);
    assertSharedFailure(report(WEB, cause, EVENT, cause), MARKER);
  }

  @Test
  void repeatedReportCannotSupplyTheOtherServicesMissingCause() {
    String cause = MARKER + UUID.randomUUID();
    String report = report(EVENT, "unrelated", WEB, cause);
    assertThrows(AssertionError.class, () -> assertSharedFailure(report + report, MARKER));
  }

  @Test
  void twoHookInvocationsAreDifferentFailures() {
    String report = report(EVENT, MARKER + UUID.randomUUID(), WEB, MARKER + UUID.randomUUID());
    assertThrows(AssertionError.class, () -> assertSharedFailure(report, MARKER));
  }

  private static String report(String first, String a, String second, String b) {
    return """
        "WFLYCTL0080: Failed services" => {
          "%s" => "Failed to start service
              Caused by: %s",
          "%s" => "Failed to start service
              Caused by: %s"
        }
        """
        .formatted(first, a, second, b);
  }
}
