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
package run.ratchet.store.oracle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;

final class OracleSchedulerKeyWidths {
  private OracleSchedulerKeyWidths() {}

  static void assertWidths(Connection connection, String semantics) throws SQLException {
    String sql =
        """
        SELECT table_name, column_name, char_used, char_length, data_length, data_type
          FROM user_tab_columns
         WHERE table_name LIKE 'SCHEDULER\\_%' ESCAPE '\\'
           AND column_name IN ('NODE_ID','OWNER_NODE','HELD_BY_NODE','PICKED_BY','LOCK_NAME',
             'SIGNAL_KEY','EXECUTION_TARGET','ARCHIVED_BY','TAG','TAGS','RESOURCE_NAME','BUSINESS_KEY',
             'IDEMPOTENCY_KEY','SET_KEY')
        """;
    try (var statement = connection.createStatement();
        var columns = statement.executeQuery(sql)) {
      int count = 0;
      boolean foundTags = false;
      while (columns.next()) {
        String column = columns.getString(2);
        String location = columns.getString(1) + "." + column;
        if ("SCHEDULER_JOB_ARCHIVE.TAGS".equals(location)) {
          foundTags = true;
          if ("C".equals(semantics)) {
            assertEquals("CLOB", columns.getString(6), location);
            continue;
          }
          assertEquals("VARCHAR2", columns.getString(6), location);
        }
        int width =
            switch (column) {
              case "TAG",
                  "ARCHIVED_BY",
                  "NODE_ID",
                  "OWNER_NODE",
                  "HELD_BY_NODE",
                  "PICKED_BY",
                  "EXECUTION_TARGET" ->
                  64;
              case "SIGNAL_KEY", "BUSINESS_KEY" -> 255;
              case "IDEMPOTENCY_KEY", "SET_KEY" -> 36;
              case "RESOURCE_NAME" -> 100;
              case "LOCK_NAME" -> 128;
              case "TAGS" -> 512;
              default -> throw new AssertionError(location);
            };
        assertEquals(semantics, columns.getString(3), location);
        assertEquals(width, columns.getInt(4), location);
        assertEquals(("C".equals(semantics) ? 4 : 1) * width, columns.getInt(5), location);
        count++;
      }
      assertTrue(foundTags);
      assertEquals("C".equals(semantics) ? 30 : 31, count);
    }
  }
}
