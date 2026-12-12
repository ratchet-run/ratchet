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
package run.ratchet.store.migration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

class TagStripReportTest {
  private final StringBuilder lines = new StringBuilder();
  private final Consumer<String> out = line -> lines.append(line).append(System.lineSeparator());

  private String result() {
    return lines.toString();
  }

  @Test
  void reportsCleanCounterpartsEvenWhenTheyPrecedeAnAffectedOwner() {
    var job = new TagStripReport.Owner("job", "one", false);
    var master = new TagStripReport.Owner("master", "two", true);
    assertTrue(
        TagStripReport.inspect(
            (accept, malformed) -> {
              accept.accept(job, List.of("gpu", "unchanged"));
              accept.accept(master, List.of("gpu", "\u3000gpu", "\u3000recurring-annotation"));
            },
            new String[] {"--require-tag", "GPU", "--exclude-tag", "\u3000GPU"},
            out));
    String report = result();
    assertTrue(report.contains("MEMBERSHIP\tjob\t\"one\"\t\"gpu\""));
    assertTrue(report.contains("SAME_OWNER_COLLISION\tmaster\t\"two\""));
    assertTrue(report.contains("CROSS_OWNER_SPELLINGS\t\"gpu\""));
    assertTrue(report.contains("NEW_ANNOTATION_MARKER\tmaster\t\"two\""));
    assertTrue(report.contains("WORKER_FILTER\trequire\t\"GPU\"\t\"gpu\"\t\"gpu\""));
    assertTrue(report.contains("WORKER_FILTER\texclude\t\"\\u3000GPU\"\t\"\\u3000gpu\"\t\"gpu\""));
    assertFalse(report.contains("unchanged"));
  }

  @Test
  void retainsInvalidValuesAndDistinguishesAnExistingAnnotationMarker() {
    assertTrue(
        TagStripReport.inspect(
            (accept, malformed) ->
                accept.accept(
                    new TagStripReport.Owner("master", "id\n", true),
                    Arrays.asList(
                        null,
                        "\u3000",
                        "X\tY",
                        "İ".repeat(33),
                        "recurring-annotation",
                        "\u3000recurring-annotation")),
            new String[0],
            out));
    for (String kind :
        List.of("EMPTY", "OVERWIDTH_UTF16", "INVALID_NULL", "CONTROL", "SAME_OWNER_COLLISION"))
      assertTrue(result().contains(kind + "\tmaster\t\"id\\u000a\""));
    assertFalse(result().contains("NEW_ANNOTATION_MARKER"));
    assertFalse(result().contains("CROSS_OWNER_SPELLINGS"));
  }

  @Test
  void showsTheCleanOwnerOfAnOldTrimOnlyLookup() {
    assertTrue(
        TagStripReport.inspect(
            (accept, malformed) -> {
              accept.accept(new TagStripReport.Owner("job", "clean", false), List.of("gpu"));
              accept.accept(
                  new TagStripReport.Owner("job", "control", false), List.of("\u001bgpu"));
            },
            new String[] {"--require-tag", "gpu"},
            out));
    assertTrue(result().contains("MEMBERSHIP\tjob\t\"clean\"\t\"gpu\""));
    assertTrue(
        result()
            .contains("LEGACY_LOOKUP\tjob\t\"control\"\t\"\\u001bgpu\"\t\"gpu\"\t\"\\u001bgpu\""));
    assertTrue(result().contains("WORKER_FILTER\trequire"));
    assertFalse(result().contains("CROSS_OWNER_SPELLINGS"));
  }

  @Test
  void reportsMalformedFieldsAlongsideOtherOwners() {
    assertTrue(
        TagStripReport.inspect(
            (accept, malformed) -> {
              malformed.accept(
                  new TagStripReport.Owner("job", "a", false), "tags field is BOOLEAN");
              accept.accept(
                  new TagStripReport.Owner("master", "b", true),
                  List.of("\u3000recurring-annotation"));
            },
            new String[0],
            out));
    assertTrue(result().contains("MALFORMED_TAG_FIELD\tjob\t\"a\""));
    assertTrue(result().contains("NEW_ANNOTATION_MARKER\tmaster\t\"b\""));
  }

  @Test
  void historicalEmptySpellingRequiresNoReview() throws Exception {
    assertFalse(
        TagStripReport.inspect(
            (accept, malformed) ->
                accept.accept(new TagStripReport.Owner("job", "one", false), List.of("")),
            new String[] {"--require-tag", " "},
            out));
    assertTrue(result().contains("CLEAN"));
    assertFalse(result().contains("EMPTY"));
  }

  @Test
  void checksConfigurationsEvenWithNoStoredTags() {
    assertTrue(
        TagStripReport.inspect(
            (accept, malformed) -> {}, new String[] {"--require-tag", "\u3000"}, out));
    assertTrue(result().contains("WORKER_FILTER\trequire\t\"\\u3000\"\t\"\\u3000\"\t\"\""));
    assertTrue(result().contains("EMPTY_WORKER_FILTER\trequire"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            TagStripReport.inspect((accept, malformed) -> {}, new String[] {"--require-tag"}, out));
  }

  @Test
  void newlyExcludedOnlyRequiredTargetMakesWorkerUnmatchable() {
    assertTrue(
        TagStripReport.inspect(
            (accept, malformed) -> {},
            new String[] {"--require-tag", "gpu", "--exclude-tag", "\u3000gpu"},
            out));
    assertTrue(result().contains("WORKER_OVERLAP\tNONE\tALL"));
    assertTrue(result().contains("WORKER_NEWLY_UNMATCHABLE"));
    assertTrue(result().contains("NEWLY_EXCLUDED_ALTERNATIVE\t\"gpu\""));
  }

  @Test
  void overlappingOneOfTwoAlternativesAllowsTheOther() {
    assertTrue(
        TagStripReport.inspect(
            (accept, malformed) -> {},
            new String[] {
              "--require-tag", "gpu", "--require-tag", "cpu", "--exclude-tag", "\u3000gpu"
            },
            out));
    assertTrue(result().contains("WORKER_OVERLAP\tNONE\tPARTIAL"));
    assertTrue(result().contains("NEWLY_EXCLUDED_ALTERNATIVE\t\"gpu\""));
    assertFalse(result().contains("UNMATCHABLE"));
    assertFalse(result().contains("EXCLUDED_ALTERNATIVE\t\"cpu\""));
  }

  @Test
  void unchangedOverlapIsInformationalAndControlOnlyOverlapCanDisappear() {
    assertFalse(
        TagStripReport.inspect(
            (accept, malformed) -> {},
            new String[] {"--require-tag", "GPU", "--exclude-tag", "gpu"},
            out));
    assertTrue(result().contains("WORKER_OVERLAP\tALL\tALL"));
    assertTrue(result().contains("WORKER_ALREADY_UNMATCHABLE"));
    assertFalse(result().contains("NEWLY_UNMATCHABLE"));
    lines.setLength(0);
    assertTrue(
        TagStripReport.inspect(
            (accept, malformed) -> {},
            new String[] {"--require-tag", "gpu", "--exclude-tag", "\u001bgpu"},
            out));
    assertTrue(result().contains("WORKER_OVERLAP\tALL\tNONE"));
    assertTrue(result().contains("NO_LONGER_EXCLUDED_ALTERNATIVE"));
  }

  @Test
  void leavesNonBreakingSpacesAndCanonicalCleanValuesAlone() {
    assertFalse(
        TagStripReport.inspect(
            (accept, malformed) ->
                accept.accept(
                    new TagStripReport.Owner("job", "one", false),
                    List.of("gpu", "\u00a0gpu\u00a0", "a,b", "é", "e\u0301")),
            new String[] {"--require-tag", "GPU"},
            out));
    assertEquals("CLEAN\tworker_filters_supplied=1" + System.lineSeparator(), result());
  }
}
