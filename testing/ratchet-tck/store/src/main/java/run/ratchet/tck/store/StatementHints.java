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

import java.util.regex.Pattern;

/** Removes statement hints from SQL seen by test observers. */
public final class StatementHints {
  private static final Pattern HINT =
      Pattern.compile(
          """
          ^(\\s*(?:/\\*(?!M!|!|\\+).*?\\*/\\s*)*+)\
          /\\*M!\\d*\\s+SET\\s+STATEMENT\\s+(?:(?!\\*/).)+?\\s+FOR\\s*\\*/\\s*\
          """,
          Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

  private StatementHints() {}

  /** Keeps leading comments and removes one MariaDB statement hint. */
  public static String strip(String sql) {
    return sql == null ? null : HINT.matcher(sql).replaceFirst("$1");
  }
}
