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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

class StatementHintsTest {
  private static final String HINT = "/*M! SET STATEMENT innodb_snapshot_isolation=OFF FOR */ ";

  @Test
  void keepsPlainSql() {
    assertEquals("  SELECT 1 ", StatementHints.strip("  SELECT 1 "));
  }

  @Test
  void stripsOneHintAndFollowingWhitespace() {
    assertEquals("SELECT 1", StatementHints.strip(HINT + "\n SELECT 1"));
    assertEquals(HINT + "SELECT 1", StatementHints.strip(HINT + HINT + "SELECT 1"));
  }

  @Test
  void stripsVersionedHint() {
    assertEquals("SELECT 1", StatementHints.strip("/*M!110602 SET STATEMENT x=1 FOR */ SELECT 1"));
  }

  @Test
  void keepsLeadingComments() {
    String comments = "  /* dynamic native SQL query */ /* second */ ";
    assertEquals(comments + "SELECT 1", StatementHints.strip(comments + HINT + "SELECT 1"));
  }

  @Test
  void leavesEmbeddedHintAlone() {
    String sql = "SELECT " + HINT + "1";
    assertEquals(sql, StatementHints.strip(sql));
  }

  @Test
  void acceptsNull() {
    assertNull(StatementHints.strip(null));
  }
}
