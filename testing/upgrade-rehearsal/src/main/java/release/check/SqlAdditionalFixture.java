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
package release.check;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrator;

public class SqlAdditionalFixture extends AdditionalFixture {
  // Every store-facing node reference in the released 0.5.0 SQL schema.
  private static final List<String> NODE_FIELDS =
      List.of(
          "scheduler_node.node_id",
          "scheduler_lock.owner_node",
          "scheduler_job.execution_target",
          "scheduler_job_queue.picked_by",
          "scheduler_job_queue.execution_target",
          "scheduler_recurring_job.execution_target",
          "scheduler_recurring_job_archive.execution_target",
          "scheduler_job_execution.node_id",
          "scheduler_resource_permit.node_id");

  public static void main(String[] args) throws Exception {
    String phase = args[0];
    String store = args[1];
    var ds =
        new DriverManagerDataSource(
            System.getenv("SPRING_DATASOURCE_URL"),
            System.getenv("SPRING_DATASOURCE_USERNAME"),
            System.getenv("SPRING_DATASOURCE_PASSWORD"));
    if (phase.equals("accept-migrated")) {
      String name = Character.toUpperCase(store.charAt(0)) + store.substring(1);
      var dialect =
          Class.forName("run.ratchet.store." + store + "." + name + "SchemaMigrationDialect")
              .asSubclass(SchemaMigrationDialect.class)
              .getConstructor()
              .newInstance();
      new SchemaMigrator(ds, dialect).migrate();
    }
    try (var c = ds.getConnection()) {
      c.setAutoCommit(false);
      try {
        String rawSignal = phase.equals("accept-migrated") ? SIGNAL : storedRawSignal(c, store);
        switch (phase) {
          case "accept-inspect" -> inspect(c, store, RAW_NODE, rawSignal, "GPU");
          case "accept-repair" -> {
            var counts = inspect(c, store, RAW_NODE, rawSignal, "GPU");
            var heartbeat = heartbeat(c, RAW_NODE);
            for (var field : NODE_FIELDS) {
              var parts = field.split("\\.");
              try (var update =
                  c.prepareStatement(
                      "UPDATE " + parts[0] + " SET " + parts[1] + "=? WHERE " + parts[1] + "=?")) {
                update.setString(1, NODE);
                update.setString(2, RAW_NODE);
                check(update.executeUpdate() == counts.get(field), "repair row count for " + field);
              }
            }
            try (var stmt =
                c.prepareStatement(
                    "UPDATE scheduler_job_queue SET signal_key=? WHERE job_id=? AND"
                        + " status='WAITING' AND signal_key=?")) {
              stmt.setString(1, SIGNAL);
              bind(stmt, 2, store, id("signal"));
              stmt.setString(3, rawSignal);
              check(stmt.executeUpdate() == 1, "repair exactly the seeded waiting job");
            }
            check(
                counts.equals(inspect(c, store, NODE, SIGNAL, "GPU")),
                "preserve all node references");
            check(
                heartbeat.equals(heartbeat(c, NODE)), "preserve heartbeat and original node start");
          }
          case "accept-migrated" -> inspect(c, store, NODE, SIGNAL, "gpu");
          default -> throw new IllegalArgumentException(phase);
        }
        c.commit();
        if (phase.equals("accept-inspect")) {
          java.nio.file.Files.writeString(
              java.nio.file.Path.of(System.getenv("ACCEPT_SIGNAL_ESCAPE")),
              rawSignal.equals(RAW_SIGNAL) ? "\\u3000" : "\\u0020");
        }
      } catch (Exception e) {
        c.rollback();
        throw e;
      }
    }
    System.out.println("Verified " + phase + " for " + store);
  }

  private static String storedRawSignal(Connection c, String store) throws SQLException {
    if (!store.equals("sqlserver")) return RAW_SIGNAL;
    try (var stmt =
            c.prepareStatement(
                "SELECT collation_name, COLLATIONPROPERTY(collation_name,'CodePage') FROM"
                    + " sys.columns WHERE object_id=OBJECT_ID('scheduler_job_queue') AND"
                    + " name='signal_key'");
        var row = stmt.executeQuery()) {
      check(row.next(), "SQL Server signal_key column collation");
      String collation = row.getString(1);
      int codePage = row.getInt(2);
      // The released VARCHAR column maps U+3000 to ASCII SPACE on CP1252. The separate
      // UTF-8 database exercises the original character through the same released schema.
      String requested = System.getenv("RATCHET_ACCEPT_SQLSERVER_PROFILE");
      check(
          ("legacy".equals(requested) && codePage == 1252)
              || ("utf8".equals(requested) && codePage == 65001),
          "Set RATCHET_ACCEPT_SQLSERVER_PROFILE=legacy or utf8 to match the signal_key collation "
              + collation);
      boolean fallback = codePage == 1252;
      System.out.println(
          "SQL Server signal_key "
              + collation
              + " (code page "
              + codePage
              + "), expected stored suffix "
              + (fallback ? "U+0020" : "U+3000"));
      return fallback ? SIGNAL + " " : RAW_SIGNAL;
    }
  }

  private static Map<String, Integer> inspect(
      Connection c, String store, String node, String signal, String masterTag) throws Exception {
    var counts = new LinkedHashMap<String, Integer>();
    for (var field : NODE_FIELDS) {
      var parts = field.split("\\.");
      int count = 0;
      try (var stmt =
          c.prepareStatement(
              "SELECT " + parts[1] + " FROM " + parts[0] + " WHERE " + parts[1] + " IN (?,?)")) {
        stmt.setString(1, NODE);
        stmt.setString(2, RAW_NODE);
        try (var rows = stmt.executeQuery()) {
          while (rows.next()) {
            // Java equality also rejects aliases returned by legacy case/padding-insensitive
            // collations.
            check(node.equals(rows.getString(1)), "unexpected owner spelling in " + field);
            count++;
          }
        }
      }
      counts.put(field, count);
    }
    check(
        counts.get("scheduler_node.node_id") == 1,
        "one provider node under the expected identifier");
    check(
        one(
                c,
                store,
                "SELECT signal_key FROM scheduler_job_queue WHERE status='WAITING' AND job_id=?",
                id("signal"))
            .equals(signal),
        "exact stored signal suffix on the waiting job");
    check(
        "PENDING"
            .equals(
                one(
                    c,
                    store,
                    "SELECT status FROM scheduler_job_queue WHERE job_id=?",
                    id("oneoff"))),
        "original one-off remains pending");
    check(
        "1"
            .equals(
                one(c, store, "SELECT '1' FROM scheduler_recurring_job WHERE id=?", id("master"))),
        "original recurring master remains registered");
    for (String label : List.of("oneoff", "master")) {
      String expected = label.equals("oneoff") ? "gpu" : masterTag;
      try (var stmt = c.prepareStatement("SELECT tag FROM scheduler_job_tag WHERE job_id=?")) {
        bind(stmt, 1, store, id(label));
        var gpu = new java.util.ArrayList<String>();
        try (var rows = stmt.executeQuery()) {
          while (rows.next()) {
            String tag = rows.getString(1);
            if ("gpu".equalsIgnoreCase(tag.strip())) gpu.add(tag);
          }
        }
        check(gpu.equals(List.of(expected)), label + " exact persisted GPU tag " + expected);
      }
    }
    if (store.equals("mysql") || store.equals("sqlserver")) {
      for (String principal : List.of("alice", "Alice")) {
        check(
            one(
                    c,
                    store,
                    "SELECT caller_principal FROM scheduler_job WHERE job_id=?",
                    id(principal))
                .equals(principal),
            "retain submitted caller " + principal);
      }
    }
    return counts;
  }

  private static List<java.sql.Timestamp> heartbeat(Connection c, String node) throws SQLException {
    try (var stmt =
        c.prepareStatement("SELECT heartbeat_ts,started_at FROM scheduler_node WHERE node_id=?")) {
      stmt.setString(1, node);
      try (var rows = stmt.executeQuery()) {
        check(rows.next(), "missing provider heartbeat");
        return List.of(rows.getTimestamp(1), rows.getTimestamp(2));
      }
    }
  }

  private static String one(Connection c, String store, String sql, UUID id) throws Exception {
    try (var stmt = c.prepareStatement(sql)) {
      bind(stmt, 1, store, id);
      try (var rows = stmt.executeQuery()) {
        check(rows.next(), sql + " missing fixture row " + id);
        String value = rows.getString(1);
        check(!rows.next(), sql + " ambiguous fixture row " + id);
        return value;
      }
    }
  }

  private static void bind(java.sql.PreparedStatement stmt, int index, String store, UUID id)
      throws SQLException {
    if (store.equals("postgresql")) stmt.setObject(index, id);
    else
      stmt.setBytes(
          index,
          java.nio.ByteBuffer.allocate(16)
              .putLong(id.getMostSignificantBits())
              .putLong(id.getLeastSignificantBits())
              .array());
  }
}
