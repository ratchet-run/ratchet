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
package run.ratchet.store.migration.internal;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import org.jboss.logging.Logger;
import run.ratchet.api.KeyRule;

/** Full exact-spelling inventory of stored node IDs and lock names. */
public final class StoredOwnerReport {

  public record Field(
      String source, String name, KeyRule kind, boolean identity, boolean required) {}

  private static final class Counts {
    private final Map<String, Long> byField = new TreeMap<>();
    private long definitions;
    private long references;

    void add(Field field) {
      byField.merge(field.source() + "." + field.name(), 1L, Long::sum);
      if (field.identity()) {
        definitions++;
      } else {
        references++;
      }
    }
  }

  private final Map<KeyRule, Map<String, Counts>> owners = new EnumMap<>(KeyRule.class);

  public void add(Field field, String value) {
    if (value == null) {
      if (field.required()) {
        throw new IllegalStateException(
            "Missing required owner value " + field.source() + "." + field.name());
      }
      return;
    }
    owners
        .computeIfAbsent(field.kind(), unused -> new TreeMap<>())
        .computeIfAbsent(value, unused -> new Counts())
        .add(field);
  }

  /** Prints the complete inventory. A true result means at least one spelling needs review. */
  public boolean write(Consumer<String> out) {
    boolean review = false;
    for (var namespace : owners.entrySet()) {
      KeyRule kind = namespace.getKey();
      var groups = new TreeMap<String, List<String>>();
      for (var owner : namespace.getValue().entrySet()) {
        String value = owner.getKey();
        String stripped = value.strip();
        var counts = owner.getValue();
        String key = kind + "\t" + quote(value);
        out.accept(
            "OWNER\t"
                + key
                + "\t"
                + quote(stripped)
                + "\tdefinitions="
                + counts.definitions
                + "\treferences="
                + counts.references);
        counts.byField.forEach(
            (field, count) -> out.accept("FIELD_COUNT\t" + key + "\t" + field + "\t" + count));
        groups.computeIfAbsent(stripped, unused -> new ArrayList<>()).add(value);
        if (!value.equals(stripped)) {
          out.accept("PADDED\t" + key);
          review = true;
        }
        if (stripped.isEmpty()) {
          out.accept("EMPTY\t" + key);
          review = true;
        }
        if (value.chars().anyMatch(Character::isISOControl)) {
          out.accept("CONTROL\t" + key);
          review = true;
        }
        if (stripped.length() > kind.maxLength()) {
          out.accept("OVERWIDTH_UTF16\t" + key);
          review = true;
        }
      }
      for (var group : groups.entrySet()) {
        if (group.getValue().size() > 1) {
          String prefix = "COLLISION\t" + kind + "\t" + quote(group.getKey()) + "\t";
          group.getValue().forEach(value -> out.accept(prefix + quote(value)));
          review = true;
        }
      }
    }
    out.accept(review ? "REVIEW" : "CLEAN");
    return review;
  }

  public static Consumer<String> logRecords(Logger logger) {
    if (!logger.isInfoEnabled()) {
      throw new IllegalStateException(
          "Enable INFO logging for " + logger.getName() + " to receive the owner report");
    }
    return logger::info;
  }

  private static String quote(String value) {
    var escaped = new StringBuilder("\"");
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c > ' ' && c < 127 && c != '"' && c != '\\') {
        escaped.append(c);
      } else {
        escaped.append("\\u").append(HexFormat.of().toHexDigits(c));
      }
    }
    return escaped.append('"').toString();
  }
}
