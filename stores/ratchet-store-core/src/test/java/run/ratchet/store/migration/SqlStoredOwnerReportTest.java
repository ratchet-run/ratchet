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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SqlStoredOwnerReportTest {

  @Test
  void keepsExactOwnersAndCountsEveryReference() throws Exception {
    Map<String, List<String>> values = new LinkedHashMap<>();
    values.put(
        "SELECT held_by_node FROM scheduler_business_key_reservation", Arrays.asList("node", null));
    values.put("SELECT node_id FROM scheduler_event_outbox", List.of("audit-only"));
    values.put("SELECT node_id FROM scheduler_node", List.of("node", " node", "NODE"));
    values.put("SELECT lock_name FROM scheduler_lock", List.of("node", "node "));
    values.put("SELECT owner_node FROM scheduler_lock", List.of("node", "another"));
    values.put("SELECT picked_by FROM scheduler_job_queue", List.of("node", "node"));
    values.put("SELECT node_id FROM scheduler_job_execution", List.of("node"));
    values.put("SELECT node_id FROM scheduler_resource_permit", List.of("node", " node"));

    var connection = mock(Connection.class);
    var seen = new ArrayList<String>();
    var statements = new ArrayList<PreparedStatement>();
    when(connection.prepareStatement(anyString()))
        .thenAnswer(
            invocation -> {
              String sql = invocation.getArgument(0);
              seen.add(sql);
              var items = values.get(sql).iterator();
              var rows = mock(ResultSet.class);
              when(rows.next()).thenAnswer(unused -> items.hasNext());
              when(rows.getString(1)).thenAnswer(unused -> items.next());
              var statement = mock(PreparedStatement.class);
              statements.add(statement);
              when(statement.executeQuery()).thenReturn(rows);
              return statement;
            });
    var output = new ArrayList<String>();
    assertTrue(
        SqlStoredKeyCheck.reportOwners(
            connection, SqlStoredKeyCheck.Dialect.POSTGRESQL, output::add));
    var setup = inOrder(connection);
    setup.verify(connection).setReadOnly(true);
    setup.verify(connection).setAutoCommit(false);
    setup.verify(connection).prepareStatement(seen.get(0));
    assertEquals(List.copyOf(values.keySet()), seen);
    for (var statement : statements) {
      verify(statement).setFetchSize(512);
    }
    assertTrue(output.contains("OWNER\tNODE_ID\t\"node\"\t\"node\"\tdefinitions=1\treferences=6"));
    assertTrue(
        output.contains(
            "OWNER\tNODE_ID\t\"audit-only\"\t\"audit-only\"\tdefinitions=0\treferences=1"));
    assertTrue(
        output.contains("OWNER\tLOCK_NAME\t\"node\"\t\"node\"\tdefinitions=1\treferences=0"));
    assertTrue(output.contains("FIELD_COUNT\tNODE_ID\t\"node\"\tscheduler_job_queue.picked_by\t2"));
    assertEquals(
        List.of(
            "COLLISION\tNODE_ID\t\"node\"\t\"\\u0020node\"",
            "COLLISION\tNODE_ID\t\"node\"\t\"node\"",
            "COLLISION\tLOCK_NAME\t\"node\"\t\"node\"",
            "COLLISION\tLOCK_NAME\t\"node\"\t\"node\\u0020\""),
        output.stream().filter(line -> line.startsWith("COLLISION\t")).toList());
    assertEquals("REVIEW", output.get(output.size() - 1));
  }

  @Test
  void refusesToPrintAnIncompleteInventory() throws Exception {
    var connection = mock(Connection.class);
    var statement = mock(PreparedStatement.class);
    var empty = mock(ResultSet.class);
    when(statement.executeQuery()).thenReturn(empty);
    when(connection.prepareStatement("SELECT held_by_node FROM scheduler_business_key_reservation"))
        .thenReturn(statement);
    when(connection.prepareStatement("SELECT node_id FROM scheduler_event_outbox"))
        .thenThrow(new SQLException("Outbox unavailable"));
    var output = new ArrayList<String>();

    var failure =
        assertThrows(
            SQLException.class,
            () ->
                SqlStoredKeyCheck.reportOwners(
                    connection, SqlStoredKeyCheck.Dialect.MYSQL, output::add));
    assertTrue(failure.getMessage().contains("scheduler_event_outbox.node_id"));
    assertEquals(List.of(), output);
  }
}
