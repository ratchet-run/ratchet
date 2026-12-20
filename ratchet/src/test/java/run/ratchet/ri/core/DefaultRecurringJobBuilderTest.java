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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.JobOptions;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;

class DefaultRecurringJobBuilderTest {

  @Test
  void withOptionsRejectsNull() {
    DefaultRecurringJobBuilder builder = newBuilder();

    assertThrows(NullPointerException.class, () -> builder.withOptions(null));
  }

  @Test
  void withTagsDefensivelyCopiesCallerList() {
    DefaultRecurringJobBuilder builder = newBuilder();
    List<String> tags = new ArrayList<>(List.of("alpha"));

    builder.withTags(tags);
    tags.add("beta");

    assertEquals(List.of("alpha"), builder.tags());
    assertThrows(UnsupportedOperationException.class, () -> builder.tags().add("gamma"));
  }

  @Test
  void withTagsNormalizesAndOmitsBlankEntries() {
    DefaultRecurringJobBuilder builder = newBuilder();

    builder.withTags(List.of("  I  ", "Équipe", "", "  "));

    assertEquals(List.of("i", "équipe"), builder.tags());
    assertThrows(NullPointerException.class, () -> builder.withTags(Arrays.asList("ok", null)));
    assertEquals(List.of("i", "équipe"), builder.tags());
  }

  @Test
  void tagsRetainUnicodePaddingAndDistinctUnicodeSpellings() {
    var builder = newBuilder();
    builder.withTags(List.of(" \u3000GPU\u3000 ", " É ", " E\u0301 "));
    assertEquals(List.of("gpu", "é", "e\u0301"), builder.tags());
  }

  @Test
  void withTagsRejectsReservedTagAfterNormalization() {
    for (String tag : List.of("recurring-annotation", " Recurring-Annotation ")) {
      var error =
          assertThrows(
              IllegalArgumentException.class, () -> newBuilder().withTags(List.of("ok", tag)));
      assertEquals(
          "Tag 'recurring-annotation' is reserved for @Recurring schedules. Choose another tag.",
          error.getMessage());
    }
  }

  @Test
  void annotationBuilderAcceptsReservedTag() {
    var builder =
        new DefaultRecurringJobBuilder(
            "* * * * * ?", ZoneId.of("UTC"), () -> {}, ignored -> null, true);
    builder.withTags(List.of(" Recurring-Annotation "));
    assertEquals(List.of("recurring-annotation"), builder.tags());
  }

  @Test
  void withTagsTreatsNullAsEmptyReplacement() {
    DefaultRecurringJobBuilder builder = newBuilder();

    builder.withTags(List.of("alpha"));
    builder.withTags(null);

    assertEquals(List.of(), builder.tags());
  }

  @Test
  void platformAndVirtualUseLastCallWinsSemantics() {
    DefaultRecurringJobBuilder builder = newBuilder();

    builder.virtual().platform();
    assertEquals(ExecutorTargets.PLATFORM, builder.executionTarget());

    builder.virtual();
    assertEquals(ExecutorTargets.VIRTUAL, builder.executionTarget());
  }

  @Test
  void misfirePolicyDefaultsToCompatibilityCatchUp() {
    assertEquals(RecurringMisfirePolicy.defaults(), newBuilder().misfirePolicy());
  }

  @Test
  void withMisfirePolicyReplacesPolicyAndRejectsNull() {
    DefaultRecurringJobBuilder builder = newBuilder();

    builder.withMisfirePolicy(RecurringMisfirePolicy.skip());

    assertEquals(RecurringMisfirePolicy.skip(), builder.misfirePolicy());
    assertThrows(NullPointerException.class, () -> builder.withMisfirePolicy(null));
  }

  @Test
  void withOverlapPolicyReplacesTheDefaultAndRejectsNull() {
    DefaultRecurringJobBuilder builder = newBuilder();
    assertEquals(RecurringOverlapPolicy.ALLOW, builder.overlapPolicy());

    builder.withOverlapPolicy(RecurringOverlapPolicy.SKIP);

    assertEquals(RecurringOverlapPolicy.SKIP, builder.overlapPolicy());
    assertThrows(NullPointerException.class, () -> builder.withOverlapPolicy(null));
  }

  @Test
  void withBusinessKeyUsesThePortableContract() {
    DefaultRecurringJobBuilder builder = newBuilder();

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, () -> builder.withBusinessKey("récurrent"));

    assertEquals(
        "Business key must contain only printable ASCII characters (U+0020-U+007E)",
        exception.getMessage());
  }

  @Test
  void withResourceTrimsTheNameAndTreatsNullOrBlankAsNoResource() {
    DefaultRecurringJobBuilder builder = newBuilder();
    assertNull(builder.resourceName());

    builder.withResource("  nightly-export ");
    assertEquals("nightly-export", builder.resourceName());

    builder.withResource(" \t");
    assertNull(builder.resourceName());
    builder.withResource("nightly-export").withResource(null);
    assertNull(builder.resourceName());
  }

  @Test
  void withResourceRejectsTheNamesThatOtherBuildersReject() {
    DefaultRecurringJobBuilder builder = newBuilder();

    assertEquals(
        "Resource name must be at most 100 characters, got 101",
        assertThrows(IllegalArgumentException.class, () -> builder.withResource("r".repeat(101)))
            .getMessage());
    assertEquals(
        "Resource name must contain only printable ASCII characters (U+0020-U+007E)",
        assertThrows(IllegalArgumentException.class, () -> builder.withResource("gp\u00fc"))
            .getMessage());
  }

  private static DefaultRecurringJobBuilder newBuilder() {
    DefaultRecurringJobBuilder builder =
        new DefaultRecurringJobBuilder("* * * * * ?", ZoneId.of("UTC"), () -> {}, ignored -> null);
    builder.withOptions(JobOptions.defaults());
    return builder;
  }
}
