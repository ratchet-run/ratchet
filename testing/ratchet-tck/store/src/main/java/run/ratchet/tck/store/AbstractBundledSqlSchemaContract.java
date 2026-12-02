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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import org.junit.jupiter.api.Test;
import run.ratchet.api.KeyRule;
import run.ratchet.store.schema.SchemaSpec;

/** Physical metadata for the bundled SQL schemas, including columns that carry a node ID. */
public abstract class AbstractBundledSqlSchemaContract extends AbstractSchemaConformanceContract {
  @Test
  void schedulerKeyColumnsMatchKeyRules() throws SQLException {
    try (Connection c = openConnection()) {
      verify(c, expectedSchema());
    }
  }

  private static final Map<String, KeyRule> COLUMNS =
      Map.ofEntries(
          Map.entry("business_key", KeyRule.BUSINESS_KEY),
          Map.entry("idempotency_key", KeyRule.IDEMPOTENCY_KEY),
          Map.entry("tag", KeyRule.TAG),
          Map.entry("resource_name", KeyRule.RESOURCE_NAME),
          Map.entry("set_key", KeyRule.PARTITION_SET_KEY),
          Map.entry("node_id", KeyRule.NODE_ID),
          Map.entry("owner_node", KeyRule.NODE_ID),
          Map.entry("held_by_node", KeyRule.NODE_ID),
          Map.entry("picked_by", KeyRule.NODE_ID),
          // ArchiveStore also accepts other audit actors. Check capacity for node IDs here;
          // archive values themselves are not normalized as node IDs.
          Map.entry("archived_by", KeyRule.NODE_ID),
          Map.entry("lock_name", KeyRule.LOCK_NAME),
          Map.entry("signal_key", KeyRule.SIGNAL_KEY),
          Map.entry("execution_target", KeyRule.EXECUTION_TARGET));

  // Use the effective column collation. PostgreSQL permits user-defined deterministic
  // collations; those use a bytewise tie-breaker for otherwise equivalent strings.
  private static final Map<String, String> QUERIES =
      Map.of(
          "MySQL",
              """
        SELECT table_name, column_name, data_type, character_maximum_length,
               IF(collation_name = 'utf8mb4_bin', 1, 0)
        FROM information_schema.columns WHERE table_schema = DATABASE()
        """,
          "Microsoft SQL Server",
              """
        SELECT table_name, column_name, data_type, character_maximum_length,
               CASE WHEN collation_name = 'Latin1_General_100_BIN2' THEN 1 ELSE 0 END
        FROM information_schema.columns WHERE table_schema = SCHEMA_NAME()
        """,
          "PostgreSQL",
              """
        SELECT c.table_name, c.column_name, c.data_type, c.character_maximum_length,
               CASE WHEN coll.collisdeterministic THEN 1 ELSE 0 END
        FROM information_schema.columns c
        JOIN pg_namespace ns ON ns.nspname = c.table_schema
        JOIN pg_class t ON t.relnamespace = ns.oid AND t.relname = c.table_name
        JOIN pg_attribute a ON a.attrelid = t.oid AND a.attname = c.column_name
        LEFT JOIN pg_collation coll ON coll.oid = a.attcollation
        WHERE c.table_schema = current_schema()
        """,
          "Oracle",
              """
        SELECT table_name, column_name, data_type, char_length,
               CASE WHEN collation = 'BINARY'
                      OR (collation = 'USING_NLS_COMP' AND
                          (SELECT value FROM nls_session_parameters WHERE parameter = 'NLS_COMP') = 'BINARY')
                    THEN 1 ELSE 0 END
        FROM user_tab_columns
        """);

  static void verify(Connection connection, SchemaSpec schema) throws SQLException {
    String product = connection.getMetaData().getDatabaseProductName();
    String query = QUERIES.get(product);
    assertNotNull(query, "Missing bundled key-column metadata query for " + product);
    Map<String, PhysicalColumn> columns = new HashMap<>();
    try (var statement = connection.createStatement();
        var rs = statement.executeQuery(query)) {
      while (rs.next()) {
        String name = rs.getString(2).toLowerCase(Locale.ROOT);
        if (COLUMNS.containsKey(name)) {
          String table = rs.getString(1).toLowerCase(Locale.ROOT);
          int width = rs.getInt(4);
          Integer declaredWidth = rs.wasNull() ? null : width;
          columns.put(
              table + "." + name,
              new PhysicalColumn(
                  rs.getString(3).toLowerCase(Locale.ROOT), declaredWidth, rs.getInt(5) == 1));
        }
      }
    }
    var seen = EnumSet.noneOf(KeyRule.class);
    for (var table : schema.tables()) {
      for (var column : table.columns()) {
        KeyRule rule = COLUMNS.get(column.name());
        if (rule == null) continue;
        seen.add(rule);
        String name = table.name() + "." + column.name();
        PhysicalColumn actual = columns.get(name);
        assertNotNull(actual, name);
        assertTrue(actual.exactComparison(), product + " collation on " + name);
        String type =
            switch (product) {
              case "MySQL" -> "varchar";
              case "Microsoft SQL Server" -> "nvarchar";
              case "Oracle" -> "varchar2";
              case "PostgreSQL" -> rule == KeyRule.BUSINESS_KEY ? "text" : "character varying";
              default -> throw new AssertionError(product);
            };
        assertEquals(type, actual.type(), name);
        // PostgreSQL's TEXT can hold every legal business key. Oracle's declared width is
        // checked here; its database character set and byte/character semantics belong to #501.
        Integer width = type.equals("text") ? null : rule.maxLength();
        assertEquals(width, actual.width(), name);
      }
    }
    assertEquals(EnumSet.allOf(KeyRule.class), seen, "Key rules represented in the schema");
  }

  private record PhysicalColumn(String type, Integer width, boolean exactComparison) {}
}
