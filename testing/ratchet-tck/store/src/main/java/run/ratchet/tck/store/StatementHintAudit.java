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
package run.ratchet.tck.store;

import java.util.Locale;
import java.util.Optional;
import java.util.regex.Pattern;

/** Audits SQL in the MariaDB general log for the snapshot isolation hint. */
public final class StatementHintAudit {
  /** How a statement contributes to the hint audit. */
  public enum Kind {
    HINTED,
    PLAIN_READ,
    IGNORED,
    UNHINTED_WRITE
  }

  private static final Pattern COMMENT = Pattern.compile("(?is)^/\\*(?!M!|!).*?\\*/");
  private static final Pattern HINT =
      Pattern.compile(
          "(?i)^/\\*M!\\s*\\d*\\s*SET\\s+STATEMENT\\s+innodb_snapshot_isolation\\s*=\\s*OFF\\s+FOR\\s*\\*/");
  private static final Pattern CONTROL =
      Pattern.compile(
          "^(SET|COMMIT|ROLLBACK|START TRANSACTION|BEGIN|SAVEPOINT|RELEASE|XA|SHOW|USE)\\b");
  private static final Pattern LOCK =
      Pattern.compile("\\b(FOR (UPDATE|SHARE)|LOCK IN SHARE MODE)\\b");
  private static final Pattern TOKENS = Pattern.compile("\\w+|[()]");
  private static final Pattern HOUSEKEEPING =
      Pattern.compile(
          "^SELECT (?:@@[\\w.]+|\\w+\\([^()]*\\))(?: *, *(?:@@[\\w.]+|\\w+\\([^()]*\\)))*;?$");
  private static final Pattern WRITE =
      Pattern.compile("^(?:INSERT (?:IGNORE )?INTO|REPLACE INTO|UPDATE|DELETE FROM) (\\w+)\\b");

  private StatementHintAudit() {}

  /** Classifies a statement, treating locking reads as writes. */
  public static Kind classify(String sql) {
    String statement = stripComments(sql);
    if (HINT.matcher(statement).find()) {
      return Kind.HINTED;
    }
    String body = normalize(statement);
    if (CONTROL.matcher(body).find()) {
      return Kind.IGNORED;
    }
    if (!isSelect(body) || LOCK.matcher(body).find()) {
      return Kind.UNHINTED_WRITE;
    }
    return HOUSEKEEPING.matcher(body).matches() && !body.contains(" FROM ")
        ? Kind.IGNORED
        : Kind.PLAIN_READ;
  }

  /** Returns the target table of a hinted write, if present. */
  public static Optional<String> hintedWriteTable(String sql) {
    var hint = HINT.matcher(stripComments(sql));
    if (!hint.find()) {
      return Optional.empty();
    }
    var write = WRITE.matcher(normalize(stripComments(hint.replaceFirst(""))));
    return write.find() ? Optional.of(write.group(1).toLowerCase(Locale.ROOT)) : Optional.empty();
  }

  private static String stripComments(String sql) {
    String rest = sql.stripLeading();
    var comment = COMMENT.matcher(rest);
    while (comment.find()) {
      rest = rest.substring(comment.end()).stripLeading();
      comment.reset(rest);
    }
    return rest;
  }

  private static String normalize(String sql) {
    return sql.replaceAll("(?s)'(?:[^'\\\\]++|\\\\.)*+'|/\\*(?![Mm]?!).*?\\*/", " ")
        .replace("`", "")
        .strip()
        .replaceAll("\\s+", " ")
        .toUpperCase(Locale.ROOT);
  }

  // Skip CTE bodies so their SELECTs cannot hide a final write.
  private static boolean isSelect(String sql) {
    var tokens = TOKENS.matcher(sql.replaceFirst("^(?:\\( *)+", ""));
    if (!tokens.find()) {
      return false;
    }
    if (!tokens.group().equals("WITH")) {
      return tokens.group().equals("SELECT") && tokens.start() == 0;
    }
    int depth = 0;
    while (tokens.find()) {
      switch (tokens.group()) {
        case "(" -> depth++;
        case ")" -> depth--;
        case "SELECT", "UPDATE", "DELETE", "INSERT", "REPLACE" -> {
          if (depth == 0) {
            return tokens.group().equals("SELECT");
          }
        }
        default -> {}
      }
    }
    return false;
  }
}
