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
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

/** Reports persisted spellings affected by the 0.6.0 key whitespace rule. */
public final class StoredKeyCheck {
  public static final int SAMPLE_LIMIT = 10;
  private static final int MAX_FINDINGS = 20;
  private static final int EDGE_CODE_POINTS = 32;
  private static final int[] WHITESPACE =
      IntStream.rangeClosed(0, Character.MAX_VALUE).filter(Character::isWhitespace).toArray();
  private final List<String> findings = new ArrayList<>();

  public static IntStream whitespace() {
    // Character.isWhitespace(int), which String.strip uses, only has BMP members.
    return Arrays.stream(WHITESPACE);
  }

  public void inspect(String table, String field, String raw) {
    if (raw == null || findings.size() >= MAX_FINDINGS) return;
    String stripped = raw.strip();
    if (!raw.equals(stripped) || stripped.isEmpty()) {
      String finding = table + "." + field + " " + quote(raw) + " -> " + quote(stripped);
      if (!findings.contains(finding)) findings.add(finding);
    }
  }

  private static String quote(String value) {
    var out = new StringBuilder("\"");
    int count = value.codePointCount(0, value.length());
    if (count <= 2 * EDGE_CODE_POINTS) {
      appendEscaped(out, value);
    } else {
      appendEscaped(out, value.substring(0, value.offsetByCodePoints(0, EDGE_CODE_POINTS)));
      out.append("…[").append(count - 2 * EDGE_CODE_POINTS).append(" code points omitted]…");
      appendEscaped(
          out, value.substring(value.offsetByCodePoints(value.length(), -EDGE_CODE_POINTS)));
    }
    return out.append('"').toString();
  }

  private static void appendEscaped(StringBuilder out, String value) {
    value
        .codePoints()
        .forEach(
            c -> {
              if (Character.isWhitespace(c) || Character.isISOControl(c) || c == '"' || c == '\\') {
                out.append(String.format("\\u%04X", c));
              } else {
                out.appendCodePoint(c);
              }
            });
  }

  public void requireClean() {
    if (!findings.isEmpty()) {
      throw new SchemaMigrationException(
          "Stored keys require offline reconciliation before 0.6.0 startup "
              + "(up to "
              + SAMPLE_LIMIT
              + " matching rows per table, "
              + MAX_FINDINGS
              + " distinct samples overall): "
              + String.join(", ", findings)
              + ". Stop all writers, check for spelling collisions and repair the data before retrying.");
    }
  }
}
