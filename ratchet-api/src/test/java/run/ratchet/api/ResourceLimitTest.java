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
package run.ratchet.api;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class ResourceLimitTest {

  @Test
  void ofUsesTheDefaultRetryDelayAndNoDescription() {
    ResourceLimit limit = ResourceLimit.of("gpu", 2);

    assertEquals("gpu", limit.resourceName());
    assertEquals(2, limit.maxConcurrent());
    assertEquals(Duration.ofSeconds(5), ResourceLimit.DEFAULT_RETRY_DELAY);
    assertEquals(ResourceLimit.DEFAULT_RETRY_DELAY, limit.retryDelay());
    assertNull(limit.description());
  }

  @Test
  void withersReturnChangedCopies() {
    ResourceLimit base = ResourceLimit.of("gpu", 2);

    ResourceLimit changed =
        base.withRetryDelay(Duration.ofMillis(1500)).withDescription("GPU pool");

    assertEquals(new ResourceLimit("gpu", 2, Duration.ofMillis(1500), "GPU pool"), changed);
    assertEquals(new ResourceLimit("gpu", 2, ResourceLimit.DEFAULT_RETRY_DELAY, null), base);
    assertNull(changed.withDescription(null).description());
  }

  @Test
  void constructorRejectsNullNameAndNullRetryDelay() {
    assertThrows(NullPointerException.class, () -> ResourceLimit.of(null, 1));
    assertThrows(NullPointerException.class, () -> new ResourceLimit("gpu", 1, null, "GPU pool"));
    assertThrows(NullPointerException.class, () -> ResourceLimit.of("gpu", 1).withRetryDelay(null));
  }

  @Test
  void constructorKeepsValuesThatOnlySetResourceLimitRejects() {
    // A store reads rows that may have been written outside Ratchet, so the record itself does
    // not apply the range rules. setResourceLimit does.
    assertDoesNotThrow(() -> new ResourceLimit(" ", 0, Duration.ofMillis(-1), "é"));
  }

  @Test
  void normalizeTrimsNameAndDescription() {
    ResourceLimit normalized =
        ResourceLimit.normalizeForStorage(
            new ResourceLimit(" gpu ", 3, Duration.ofMillis(1500), "  GPU pool "));

    assertEquals(new ResourceLimit("gpu", 3, Duration.ofMillis(1500), "GPU pool"), normalized);
  }

  @Test
  void normalizeTurnsBlankDescriptionIntoNone() {
    assertNull(
        ResourceLimit.normalizeForStorage(ResourceLimit.of("gpu", 1).withDescription("  "))
            .description());
  }

  @Test
  void normalizeAcceptsTheBoundaryValues() {
    ResourceLimit limit =
        new ResourceLimit(
            "r".repeat(100), 1, Duration.ofMillis(Integer.MAX_VALUE), "d".repeat(255));
    assertEquals(limit, ResourceLimit.normalizeForStorage(limit));
    assertEquals(
        Duration.ZERO,
        ResourceLimit.normalizeForStorage(ResourceLimit.of("gpu", 1).withRetryDelay(Duration.ZERO))
            .retryDelay());
  }

  @Test
  void normalizeRejectsNullLimitAndBlankName() {
    assertEquals(
        "Resource limit must not be null",
        assertThrows(IllegalArgumentException.class, () -> ResourceLimit.normalizeForStorage(null))
            .getMessage());
    assertEquals(
        "Resource name must not be blank",
        assertThrows(
                IllegalArgumentException.class,
                () -> ResourceLimit.normalizeForStorage(ResourceLimit.of("  ", 1)))
            .getMessage());
  }

  @Test
  void normalizeRejectsMaxConcurrentBelowOne() {
    for (int max : new int[] {0, -1}) {
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () -> ResourceLimit.normalizeForStorage(ResourceLimit.of("gpu", max)));
      assertEquals(
          "Resource limit maxConcurrent must be at least 1, got " + max, exception.getMessage());
    }
  }

  @Test
  void normalizeRejectsRetryDelayOutsideZeroToIntMaxMillis() {
    for (Duration delay :
        new Duration[] {
          Duration.ofMillis(-1), Duration.ofMillis(Integer.MAX_VALUE + 1L), Duration.ofDays(36500)
        }) {
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  ResourceLimit.normalizeForStorage(
                      ResourceLimit.of("gpu", 1).withRetryDelay(delay)));
      assertEquals(
          "Resource limit retryDelay must be between 0 and 2147483647 ms, got " + delay,
          exception.getMessage());
    }
  }

  @Test
  void normalizeRejectsLongOrNonAsciiDescription() {
    assertEquals(
        "Resource description must be at most 255 characters, got 256",
        assertThrows(
                IllegalArgumentException.class,
                () ->
                    ResourceLimit.normalizeForStorage(
                        ResourceLimit.of("gpu", 1).withDescription("d".repeat(256))))
            .getMessage());
    assertEquals(
        "Resource description must contain only printable ASCII characters (U+0020-U+007E)",
        assertThrows(
                IllegalArgumentException.class,
                () ->
                    ResourceLimit.normalizeForStorage(
                        ResourceLimit.of("gpu", 1).withDescription("Größe")))
            .getMessage());
  }

  @Test
  void normalizeChecksTheNameRule() {
    assertThrows(
        IllegalArgumentException.class,
        () -> ResourceLimit.normalizeForStorage(ResourceLimit.of("r".repeat(101), 1)));
  }
}
