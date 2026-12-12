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

import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import run.ratchet.store.spi.RecurringJobStore;

/** Validates all live spellings before either store starts changing tags. */
public final class TagMigrationCheck {
  private TagMigrationCheck() {}

  /**
   * Rejects spellings that cannot be safely rewritten according to the current tag rule. The source
   * must represent the same stopped database throughout both traversals.
   *
   * @param source live memberships grouped by owner
   * @param <E> source failure type
   * @throws E if the source cannot be inspected
   */
  public static <E extends Exception> void requireSafe(TagStripReport.Source<E> source) throws E {
    var changes = new HashMap<String, String>();
    source.scan(
        (owner, tags) -> {
          for (String original : tags) {
            String normalized = checkedTag(owner, original);
            if (original.equals(normalized)) continue;
            if (owner.kind().equals("unknown") || owner.kind().equals("job+master")) {
              throw blocked(owner, "cannot establish a unique owner for " + escaped(original));
            }
            if (owner.recurring() && normalized.equals(RecurringJobStore.ANNOTATION_TAG)) {
              throw blocked(owner, "would acquire the annotation marker from " + escaped(original));
            }
            String other = changes.putIfAbsent(normalized, original);
            if (other != null && !other.equals(original)) {
              throw conflict(owner, other, original, normalized);
            }
          }
        },
        (owner, detail) -> {
          throw blocked(owner, detail);
        });
    if (changes.isEmpty()) return;
    // Include canonical spellings that were already stored, regardless of visitation order.
    source.scan(
        (owner, tags) -> {
          for (String original : tags) {
            String normalized = checkedTag(owner, original);
            String other = changes.get(normalized);
            if (other != null && !other.equals(original)) {
              throw conflict(owner, other, original, normalized);
            }
          }
        },
        (owner, detail) -> {
          throw blocked(owner, detail);
        });
    if (!Boolean.getBoolean("ratchet.migration.confirm-tag-routing")) {
      throw new SchemaMigrationException(
          "Tag migration needs worker routing review before rewriting live tags. Run the stopped-store"
              + " tag report for every worker and set -Dratchet.migration.confirm-tag-routing=true"
              + " on the migration JVM after reconciling the findings.");
    }
  }

  private static String checkedTag(TagStripReport.Owner owner, String original) {
    if (original == null) throw blocked(owner, "contains a null tag");
    try {
      return migrateTag(original);
    } catch (IllegalArgumentException failure) {
      throw blocked(owner, "invalid tag " + escaped(original) + " (" + failure.getMessage() + ")");
    }
  }

  /** Normalizes an owner's already validated list, retaining first occurrence order. */
  public static List<String> normalize(List<String> tags) {
    return tags.stream().map(TagMigrationCheck::migrateTag).distinct().toList();
  }

  // Keep the versioned transform independent of future runtime KeyRule changes.
  private static String migrateTag(String original) {
    String normalized = original.strip().toLowerCase(Locale.ROOT);
    if (normalized.isEmpty() && !original.isEmpty()) {
      throw new IllegalArgumentException(
          "nonempty tag becomes empty after stripping; rename it to a distinct nonblank tag"
              + " and update worker filters before retrying");
    }
    if (normalized.length() > 64) throw new IllegalArgumentException("over 64 UTF-16 units");
    if (original.chars().anyMatch(Character::isISOControl)) {
      throw new IllegalArgumentException("contains an ISO control");
    }
    return normalized;
  }

  private static SchemaMigrationException conflict(
      TagStripReport.Owner owner, String first, String second, String normalized) {
    return blocked(
        owner,
        "tag spellings "
            + escaped(first)
            + " and "
            + escaped(second)
            + " would both become "
            + escaped(normalized));
  }

  private static SchemaMigrationException blocked(TagStripReport.Owner owner, String detail) {
    return new SchemaMigrationException(
        "Tag migration blocked for "
            + owner.kind()
            + " "
            + owner.id()
            + ": "
            + detail
            + ". Run the stopped-store tag report and reconcile live tags and worker filters.");
  }

  private static String escaped(String raw) {
    var value = new StringBuilder();
    for (int i = 0; i < raw.length(); i++) {
      value.append("\\u").append(HexFormat.of().toHexDigits(raw.charAt(i)));
    }
    return value.toString();
  }
}
