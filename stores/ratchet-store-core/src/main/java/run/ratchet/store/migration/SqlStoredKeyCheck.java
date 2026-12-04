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

import jakarta.persistence.EntityManager;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jboss.logging.Logger;
import run.ratchet.store.internal.NativeQueries;

/** Checks persisted key spellings offline on 0.5.0 and once at startup after migration. */
public final class SqlStoredKeyCheck {
  private static final Logger log = Logger.getLogger(SqlStoredKeyCheck.class);

  private SqlStoredKeyCheck() {}

  public enum Dialect {
    MYSQL,
    ORACLE,
    POSTGRESQL,
    SQLSERVER
  }

  private record Fields(String table, List<String> names) {
    Fields(String table, String... names) {
      this(table, List.of(names));
    }
  }

  private static final List<Fields> BASELINE =
      List.of(
          new Fields("scheduler_node", "node_id"),
          new Fields("scheduler_lock", "lock_name", "owner_node"),
          new Fields("scheduler_job", "execution_target"),
          new Fields("scheduler_job_queue", "picked_by", "signal_key", "execution_target"),
          new Fields("scheduler_recurring_job", "execution_target"),
          new Fields("scheduler_recurring_job_archive", "execution_target"),
          new Fields("scheduler_job_execution", "node_id"),
          new Fields("scheduler_resource_permit", "node_id"));
  private static final List<Fields> ADDED =
      List.of(
          new Fields("scheduler_business_key_reservation", "held_by_node"),
          new Fields("scheduler_event_outbox", "node_id"));

  private static final String CHECK_ROW =
      " FROM ratchet_upgrade_check WHERE check_name = 'strip-stored-keys-v1'";

  public static void validateOnce(EntityManager em, Dialect dialect) {
    var states = NativeQueries.create(em, "SELECT completed" + CHECK_ROW).getResultList();
    if (states.isEmpty()) {
      throw new SchemaMigrationException(
          "Missing strip-stored-keys-v1 row in ratchet_upgrade_check. Apply the bundled migration before startup.");
    }
    var state = ((Number) states.get(0)).intValue();
    if (state == 1) return;
    if (state != 0)
      throw new SchemaMigrationException(
          "Invalid completion state for strip-stored-keys-v1 in ratchet_upgrade_check.");

    var check = new StoredKeyCheck();
    Stream.concat(BASELINE.stream(), ADDED.stream())
        .forEach(
            fields -> {
              var rows =
                  NativeQueries.create(em, query(dialect, fields))
                      .setMaxResults(StoredKeyCheck.SAMPLE_LIMIT)
                      .getResultList();
              for (Object row : rows) {
                Object[] values = row instanceof Object[] array ? array : new Object[] {row};
                for (int i = 0; i < values.length; i++)
                  check.inspect(fields.table(), fields.names().get(i), (String) values[i]);
              }
            });
    check.requireClean();
    NativeQueries.create(
            em,
            "UPDATE ratchet_upgrade_check SET completed = 1 WHERE check_name = 'strip-stored-keys-v1' AND completed = 0")
        .executeUpdate();
  }

  /** Checks the stopped 0.5.0 store before any migration or worker starts. */
  public static void validatePreviousRelease(Connection connection, Dialect dialect)
      throws SQLException {
    var check = new StoredKeyCheck();
    for (Fields fields : BASELINE) {
      try (var statement = connection.prepareStatement(query(dialect, fields))) {
        statement.setMaxRows(StoredKeyCheck.SAMPLE_LIMIT);
        try (var rows = statement.executeQuery()) {
          while (rows.next()) {
            for (int i = 0; i < fields.names().size(); i++) {
              check.inspect(fields.table(), fields.names().get(i), rows.getString(i + 1));
            }
          }
        }
      }
    }
    check.requireClean();
  }

  private static String query(Dialect dialect, Fields fields) {
    String where =
        fields.names().stream()
            .map(field -> predicate(dialect, field))
            .collect(Collectors.joining(" OR "));
    return "SELECT "
        + String.join(", ", fields.names())
        + " FROM "
        + fields.table()
        + " WHERE "
        + where;
  }

  private static String predicate(Dialect dialect, String field) {
    String first =
        dialect == Dialect.ORACLE ? "SUBSTR(" + field + ",1,1)" : "LEFT(" + field + ",1)";
    String last =
        dialect == Dialect.ORACLE ? "SUBSTR(" + field + ",-1,1)" : "RIGHT(" + field + ",1)";
    Function<String, String> code =
        switch (dialect) {
          case POSTGRESQL -> edge -> "ASCII(" + edge + ")";
          case SQLSERVER -> edge -> "UNICODE(" + edge + ")";
          case MYSQL -> edge -> "HEX(CONVERT(" + edge + " USING utf8mb4))";
          case ORACLE -> edge -> "RAWTOHEX(CAST(ASCIISTR(" + edge + ") AS VARCHAR2(10)))";
        };
    String codes =
        StoredKeyCheck.whitespace()
            .mapToObj(
                c ->
                    switch (dialect) {
                      case POSTGRESQL, SQLSERVER -> Integer.toString(c);
                      case MYSQL -> hexLiteral(Character.toString(c));
                      case ORACLE ->
                          hexLiteral(c < 128 ? Character.toString(c) : String.format("\\%04X", c));
                    })
            .collect(Collectors.joining(",", "(", ")"));
    // Oracle represents an empty VARCHAR2 as NULL.
    String empty =
        switch (dialect) {
          case ORACLE -> "";
          case SQLSERVER -> "DATALENGTH(" + field + ") = 0 OR ";
          default -> "OCTET_LENGTH(" + field + ") = 0 OR ";
        };
    return "("
        + empty
        + code.apply(first)
        + " IN "
        + codes
        + " OR "
        + code.apply(last)
        + " IN "
        + codes
        + ")";
  }

  private static String hexLiteral(String s) {
    return "'" + HexFormat.of().withUpperCase().formatHex(s.getBytes(StandardCharsets.UTF_8)) + "'";
  }

  private static void scanTagOwners(
      Connection connection, BiConsumer<TagStripReport.Owner, List<String>> receiver)
      throws SQLException {
    // The tag table has a polymorphic owner. Retain orphan and ambiguous owner IDs in the report.
    Object after = null;
    Object end;
    while ((end = JobTagMigration.lastOwnerInPage(connection, after)) != null) {
      scanTagPage(connection, after, end, receiver);
      after = end;
    }
  }

  private static void scanTagPage(
      Connection connection,
      Object after,
      Object end,
      BiConsumer<TagStripReport.Owner, List<String>> receiver)
      throws SQLException {
    String sql =
        """
        SELECT t.job_id, t.tag, j.job_id, r.id
        FROM scheduler_job_tag t
        LEFT JOIN scheduler_job j ON j.job_id = t.job_id
        LEFT JOIN scheduler_recurring_job r ON r.id = t.job_id
        WHERE t.job_id <= ?
        """
            + (after == null ? "" : " AND t.job_id > ?")
            + " ORDER BY t.job_id";
    try (var statement = connection.prepareStatement(sql)) {
      statement.setObject(1, end);
      if (after != null) statement.setObject(2, after);
      try (var rows = statement.executeQuery()) {
        TagStripReport.Owner current = null;
        var tags = new ArrayList<String>();
        while (rows.next()) {
          Object rawId = rows.getObject(1);
          String id =
              rawId instanceof byte[] bytes ? HexFormat.of().formatHex(bytes) : rawId.toString();
          boolean job = rows.getObject(3) != null;
          boolean master = rows.getObject(4) != null;
          String kind = master ? (job ? "job+master" : "master") : (job ? "job" : "unknown");
          var owner = new TagStripReport.Owner(kind, id, master);
          if (current != null && !owner.equals(current)) {
            receiver.accept(current, tags);
            tags.clear();
          }
          current = owner;
          tags.add(rows.getString(2));
        }
        if (current != null) receiver.accept(current, tags);
      }
    }
  }

  /** CLI for the stopped 0.5.0 database. Uses the JDBC driver on the application's classpath. */
  public static void main(String[] args) throws SQLException {
    boolean tagReport = args.length >= 2 && "--tag-report".equals(args[1]);
    if (args.length != 1 && !tagReport)
      throw new IllegalArgumentException("Supply mysql, oracle, postgresql, or sqlserver");
    var properties = new Properties();
    if (System.getenv("RATCHET_PREFLIGHT_USER") != null)
      properties.setProperty("user", System.getenv("RATCHET_PREFLIGHT_USER"));
    if (System.getenv("RATCHET_PREFLIGHT_PASSWORD") != null)
      properties.setProperty("password", System.getenv("RATCHET_PREFLIGHT_PASSWORD"));
    try (var c =
        DriverManager.getConnection(System.getenv("RATCHET_PREFLIGHT_JDBC_URL"), properties)) {
      var dialect = Dialect.valueOf(args[0].toUpperCase(Locale.ROOT));
      if (tagReport) {
        if (TagStripReport.<SQLException>inspect(
            (receiver, malformed) -> scanTagOwners(c, receiver),
            Arrays.copyOfRange(args, 2, args.length),
            TagStripReport.logRecords(log)))
          throw new IllegalStateException("Tag preflight requires operator review");
        return;
      }
      validatePreviousRelease(c, dialect);
    }
    System.out.println("0.5.0 stored keys passed the whitespace check.");
  }
}
