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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.jboss.logging.Logger;
import run.ratchet.api.KeyRule;
import run.ratchet.store.spi.RecurringJobStore;

/** Read-only preview of tag equality under a proposed strip and root-lowercase rule. */
public final class TagStripReport {
  private final TreeMap<String, Group> groups = new TreeMap<>();
  private final Consumer<String> out;
  private boolean invalid;

  private TagStripReport(Consumer<String> out) {
    this.out = out;
  }

  /** Identifies one live owner. The two owner types can use the same ID in MongoDB. */
  public record Owner(String kind, String id, boolean recurring) {}

  /** A repeatable traversal of a stopped database. Emit all tags for an owner together, once. */
  @FunctionalInterface
  public interface Source<E extends Exception> {
    void scan(BiConsumer<Owner, List<String>> receiver, BiConsumer<Owner, String> malformed)
        throws E;
  }

  private record Filter(String kind, String raw) {}

  private static final class Group {
    Owner firstOwner;
    String firstTag;
    boolean multipleOwners;
    boolean multipleTags;

    void observe(Owner owner, String tag) {
      if (firstOwner == null) {
        firstOwner = owner;
        firstTag = tag;
      } else {
        multipleOwners |= !firstOwner.equals(owner);
        multipleTags |= !firstTag.equals(tag);
      }
    }
  }

  private static String previous(String raw) {
    return raw.trim().toLowerCase(Locale.ROOT);
  }

  private void affected(String raw, String next) {
    groups.computeIfAbsent(next, unused -> new Group());
    // An old trim-only control could make the same caller input select a different owner.
    groups.computeIfAbsent(previous(raw), unused -> new Group());
  }

  private static String proposed(String raw) {
    return raw.strip().toLowerCase(Locale.ROOT);
  }

  private static boolean needsReview(String raw, String next) {
    return !raw.equals(next)
        || next.length() > KeyRule.TAG.maxLength()
        || raw.chars().anyMatch(Character::isISOControl);
  }

  /** Uses the operator CLI's configured logger for report records. */
  public static Consumer<String> logRecords(Logger logger) {
    if (!logger.isInfoEnabled())
      throw new IllegalStateException(
          "Enable INFO logging for " + logger.getName() + " to receive the tag report");
    return logger::info;
  }

  /** Prints all affected memberships and filter inputs. A true result means review is required. */
  public static <E extends Exception> boolean inspect(
      Source<E> source, String[] args, Consumer<String> out) throws E {
    var report = new TagStripReport(out);
    var filters = report.filters(args);
    // A second traversal includes clean counterparts that occur before the first affected owner.
    source.scan(
        (owner, tags) -> {
          for (String raw : tags) {
            if (raw == null) report.invalid = true;
            else {
              String next = proposed(raw);
              if (needsReview(raw, next)) report.affected(raw, next);
            }
          }
        },
        (owner, detail) -> report.invalid = true);
    if (report.invalid || !report.groups.isEmpty()) {
      source.scan(
          report::writeOwner,
          (owner, detail) ->
              out.accept(
                  "MALFORMED_TAG_FIELD\t"
                      + owner.kind()
                      + "\t"
                      + quote(owner.id())
                      + "\t"
                      + quote(detail)));
    }
    return report.finish(filters);
  }

  private List<Filter> filters(String[] args) {
    var filters = new ArrayList<Filter>();
    for (int i = 0; i < args.length; i += 2) {
      if (i + 1 == args.length
          || !(args[i].equals("--require-tag") || args[i].equals("--exclude-tag"))) {
        throw new IllegalArgumentException(
            "Supply each --require-tag or --exclude-tag followed by one literal value");
      }
      String raw = args[i + 1];
      var filter = new Filter(args[i].equals("--require-tag") ? "require" : "exclude", raw);
      filters.add(filter);
      String next = proposed(raw);
      if (needsReview(previous(raw), next) || raw.chars().anyMatch(Character::isISOControl)) {
        affected(raw, next);
      }
    }
    return filters;
  }

  private void writeOwner(Owner owner, List<String> tags) {
    var first = new HashMap<String, String>();
    var localCollisions = new HashSet<String>();
    for (String raw : tags) {
      if (raw == null) {
        out.accept("INVALID_NULL\t" + owner.kind() + "\t" + quote(owner.id()));
        invalid = true;
        continue;
      }
      String next = proposed(raw);
      Group group = groups.get(next);
      if (group == null) continue;
      group.observe(owner, raw);
      String fields =
          owner.kind() + "\t" + quote(owner.id()) + "\t" + quote(raw) + "\t" + quote(next);
      out.accept("MEMBERSHIP\t" + fields);
      if (!previous(raw).equals(next)) {
        out.accept(
            "LEGACY_LOOKUP\t"
                + owner.kind()
                + "\t"
                + quote(owner.id())
                + "\t"
                + quote(raw)
                + "\t"
                + quote(previous(raw))
                + "\t"
                + quote(next));
      }
      String prior = first.putIfAbsent(next, raw);
      if (prior != null && !prior.equals(raw) && localCollisions.add(next)) {
        out.accept("SAME_OWNER_COLLISION\t" + fields);
      }
      if (next.isEmpty() && !raw.isEmpty()) out.accept("EMPTY\t" + fields);
      if (next.length() > KeyRule.TAG.maxLength()) out.accept("OVERWIDTH_UTF16\t" + fields);
      if (raw.chars().anyMatch(Character::isISOControl)) out.accept("CONTROL\t" + fields);
      if (owner.recurring()
          && next.equals(RecurringJobStore.ANNOTATION_TAG)
          && !tags.contains(RecurringJobStore.ANNOTATION_TAG)) {
        out.accept("NEW_ANNOTATION_MARKER\t" + fields);
      }
    }
  }

  private enum Overlap {
    NONE,
    PARTIAL,
    ALL
  }

  private static Overlap overlap(Set<String> required, Set<String> excluded) {
    if (required.isEmpty() || Collections.disjoint(required, excluded)) return Overlap.NONE;
    return excluded.containsAll(required) ? Overlap.ALL : Overlap.PARTIAL;
  }

  private void writeWorkerOverlap(List<Filter> filters) {
    var oldRequired = new HashSet<String>();
    var oldExcluded = new HashSet<String>();
    var nextRequired = new HashSet<String>();
    var nextExcluded = new HashSet<String>();
    for (Filter filter : filters) {
      boolean required = filter.kind().equals("require");
      (required ? oldRequired : oldExcluded).add(previous(filter.raw()));
      (required ? nextRequired : nextExcluded).add(proposed(filter.raw()));
    }
    if (oldRequired.isEmpty() || oldExcluded.isEmpty()) return;
    var before = overlap(oldRequired, oldExcluded);
    var after = overlap(nextRequired, nextExcluded);
    out.accept("WORKER_OVERLAP\t" + before + "\t" + after);
    if (after == Overlap.ALL) {
      out.accept(before == Overlap.ALL ? "WORKER_ALREADY_UNMATCHABLE" : "WORKER_NEWLY_UNMATCHABLE");
    }
    for (Filter filter : filters) {
      if (!filter.kind().equals("require")) continue;
      String old = previous(filter.raw());
      String next = proposed(filter.raw());
      boolean wasExcluded = oldExcluded.contains(old);
      boolean nowExcluded = nextExcluded.contains(next);
      if (!wasExcluded && !nowExcluded) continue;
      String effect;
      if (!wasExcluded) effect = "NEWLY_EXCLUDED_ALTERNATIVE";
      else if (!nowExcluded) effect = "NO_LONGER_EXCLUDED_ALTERNATIVE";
      else effect = "ALREADY_EXCLUDED_ALTERNATIVE";
      out.accept(effect + "\t" + quote(filter.raw()) + "\t" + quote(old) + "\t" + quote(next));
    }
  }

  private boolean finish(List<Filter> filters) {
    for (var entry : groups.entrySet()) {
      var group = entry.getValue();
      if (group.multipleOwners && group.multipleTags) {
        out.accept("CROSS_OWNER_SPELLINGS\t" + quote(entry.getKey()));
      }
    }
    for (Filter filter : filters) {
      String raw = filter.raw();
      String next = proposed(raw);
      if (groups.containsKey(next)) {
        String fields =
            filter.kind() + "\t" + quote(raw) + "\t" + quote(previous(raw)) + "\t" + quote(next);
        out.accept("WORKER_FILTER\t" + fields);
        if (next.isEmpty() && !previous(raw).isEmpty()) {
          out.accept("EMPTY_WORKER_FILTER\t" + fields);
        }
        if (next.length() > KeyRule.TAG.maxLength())
          out.accept("OVERWIDTH_WORKER_FILTER\t" + fields);
        if (raw.chars().anyMatch(Character::isISOControl))
          out.accept("CONTROL_WORKER_FILTER\t" + fields);
      }
    }
    writeWorkerOverlap(filters);
    boolean review = invalid || !groups.isEmpty();
    out.accept((review ? "REVIEW" : "CLEAN") + "\tworker_filters_supplied=" + filters.size());
    return review;
  }

  private static String quote(String s) {
    StringBuilder escaped = new StringBuilder("\"");
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c > ' ' && c < 127 && c != '"' && c != '\\') escaped.append(c);
      else escaped.append("\\u").append(HexFormat.of().toHexDigits(c));
    }
    return escaped.append('"').toString();
  }
}
