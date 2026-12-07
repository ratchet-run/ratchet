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
package run.ratchet.tck.store.sql;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.sql.SQLException;
import java.time.Instant;
import java.util.Calendar;
import java.util.List;
import java.util.TimeZone;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.tck.store.JpaContainerFixture;

/** Checks exclusive node cutoffs against persisted SQL heartbeat timestamps. */
public abstract class AbstractSqlNodeCutoffTest {
  private static final String NODE = "cutoff-node";
  private static final String ACTIVE_NODE = "active-node";
  private static final Instant HEARTBEAT = Instant.parse("2020-01-02T03:04:05.999999Z");
  private static final Instant ACTIVE_HEARTBEAT = HEARTBEAT.plusNanos(2_000);

  protected abstract JpaContainerFixture fixture();

  @BeforeEach
  @AfterEach
  void cleanup() {
    fixture().cleanupStore();
  }

  @ParameterizedTest
  @ValueSource(ints = {-1000, -1, 0, 1, 499, 500, 999, 1000})
  void findInactiveNodesSinceUsesExclusiveCutoff(int offsetNanos) throws SQLException {
    seedNodes();

    var matchingNodes =
        fixture().store().findInactiveNodesSince(HEARTBEAT.plusNanos(offsetNanos)).stream()
            .map(NodeEntity::getId)
            .toList();

    assertEquals(offsetNanos > 0 ? List.of(NODE) : List.of(), matchingNodes);
  }

  @ParameterizedTest
  @ValueSource(ints = {-1000, -1, 0, 1, 499, 500, 999, 1000})
  void deleteInactiveNodesSinceUsesExclusiveCutoff(int offsetNanos) throws SQLException {
    seedNodes();

    int deleted = fixture().store().deleteInactiveNodesSince(HEARTBEAT.plusNanos(offsetNanos));

    boolean eligible = offsetNanos > 0;
    assertAll(
        () -> assertEquals(eligible ? 1 : 0, deleted),
        () -> assertEquals(eligible ? null : HEARTBEAT, readHeartbeat(NODE)),
        () -> assertEquals(ACTIVE_HEARTBEAT, readHeartbeat(ACTIVE_NODE)));
  }

  private void seedNodes() throws SQLException {
    var store = fixture().store();
    store.upsertHeartbeat(NODE, HEARTBEAT);
    store.upsertHeartbeat(ACTIVE_NODE, ACTIVE_HEARTBEAT);
    assertEquals(HEARTBEAT, readHeartbeat(NODE));
    assertEquals(ACTIVE_HEARTBEAT, readHeartbeat(ACTIVE_NODE));
  }

  private Instant readHeartbeat(String nodeId) throws SQLException {
    String sql = "SELECT heartbeat_ts FROM scheduler_node WHERE node_id = ?";
    try (var connection = fixture().openConnection();
        var statement = connection.prepareStatement(sql)) {
      statement.setString(1, nodeId);
      try (var rows = statement.executeQuery()) {
        if (!rows.next()) return null;
        var utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        Instant heartbeat = rows.getTimestamp(1, utc).toInstant();
        assertFalse(rows.next());
        return heartbeat;
      }
    }
  }
}
