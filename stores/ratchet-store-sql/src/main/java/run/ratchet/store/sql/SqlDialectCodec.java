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
package run.ratchet.store.sql;

import jakarta.persistence.Query;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

/** Native parameter representations and SQL fragments used by the bundled SQL stores. */
public enum SqlDialectCodec {
  // Both MySQL and MariaDB validate text assigned to a JSON column.
  MYSQL("NOW(3)", "?", SqlPartitionSetInsert.MYSQL),
  POSTGRESQL("statement_timestamp()", "CAST(? AS jsonb)", SqlPartitionSetInsert.POSTGRESQL),
  ORACLE("CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)", "?", SqlPartitionSetInsert.ORACLE),
  SQLSERVER("SYSUTCDATETIME()", "?", SqlPartitionSetInsert.SQLSERVER);

  private final String currentTimeSql;
  private final String dependencyPayloadUpdateSql;
  private final String payloadParameter;

  private final SqlPartitionSetInsert partitionSetInsert;

  SqlDialectCodec(
      String currentTimeSql, String payloadParameter, SqlPartitionSetInsert partitionSetInsert) {
    this.partitionSetInsert = partitionSetInsert;
    this.currentTimeSql = currentTimeSql;
    this.payloadParameter = payloadParameter;
    this.dependencyPayloadUpdateSql =
        """
        UPDATE scheduler_job SET row_version = row_version + 1, payload = %s, encryption_key_id = ? WHERE job_id = ?
        """
            .formatted(payloadParameter);
  }

  SqlPartitionSetInsert partitionSetInsert() {
    return partitionSetInsert;
  }

  String currentTimeSql() {
    return currentTimeSql;
  }

  String payloadParameter() {
    return payloadParameter;
  }

  String dependencyPayloadUpdateSql() {
    return dependencyPayloadUpdateSql;
  }

  String lockClaimExecutionSql() {
    if (this == MYSQL) {
      return """
          SELECT id, node_id FROM scheduler_job_execution FORCE INDEX (uq_execution_job_claim)
          WHERE job_id = ? AND claim_seq = ? FOR UPDATE
          """;
    }
    if (this == SQLSERVER) {
      // A clustered scan can take update locks on execution rows belonging to other jobs.
      return """
          SELECT id, node_id FROM scheduler_job_execution
          WITH (UPDLOCK, ROWLOCK, FORCESEEK (idx_job_execution_job (job_id)))
          WHERE job_id = CAST(? AS BINARY(16)) AND claim_seq = ?
          """;
    }
    return lockSqlWhere("scheduler_job_execution", "job_id = ? AND claim_seq = ?", "id, node_id");
  }

  String claimExecutionInsertSql() {
    String columns = " (id, job_id, claim_seq, node_id, attempt, started_at, status) ";
    String values = "VALUES (?, ?, ?, ?, ?, ?, 'RUNNING')";
    String insert = "INSERT INTO scheduler_job_execution" + columns;
    return switch (this) {
      case MYSQL -> insert + values + " ON DUPLICATE KEY UPDATE id = id";
      case POSTGRESQL -> insert + values + " ON CONFLICT (id) DO NOTHING";
      case ORACLE ->
          "INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(scheduler_job_execution(id)) */"
              + " INTO scheduler_job_execution"
              + columns
              + values;
      case SQLSERVER ->
          insert
              + """
                SELECT ?, ?, ?, ?, ?, ?, 'RUNNING'
                WHERE NOT EXISTS (
                  SELECT 1 FROM scheduler_job_execution WITH (UPDLOCK, HOLDLOCK) WHERE id = ?
                )
                """;
    };
  }

  public Object uuid(UUID id) {
    return this == POSTGRESQL ? id : binaryUuid(id);
  }

  /** Guards equality against a stripped input on dialects that ignore trailing spaces. */
  String strippedTextKeyGuard(String column) {
    return switch (this) {
      case MYSQL -> "OCTET_LENGTH(" + column + ") = OCTET_LENGTH(RTRIM(" + column + "))";
      case SQLSERVER -> "DATALENGTH(" + column + ") = DATALENGTH(RTRIM(" + column + "))";
      default -> "";
    };
  }

  public static byte[] binaryUuid(UUID id) {
    if (id == null) return null;
    return ByteBuffer.allocate(16)
        .putLong(id.getMostSignificantBits())
        .putLong(id.getLeastSignificantBits())
        .array();
  }

  String nullableUuidParameter() {
    // SQL Server binds an untyped null as nvarchar and refuses it for a BINARY(16) column.
    return this == SQLSERVER ? "CAST(? AS BINARY(16))" : "?";
  }

  String reservationInsert(int rows) {
    String into =
        "INTO scheduler_idempotency_key (idempotency_key, original_job_id, reserved_at) VALUES ";
    if (this == ORACLE)
      return "INSERT ALL " + (into + "(?, ?, ?) ").repeat(rows) + "SELECT 1 FROM dual";
    return "INSERT " + into + String.join(",", Collections.nCopies(rows, "(?, ?, ?)"));
  }

  String limitOffsetClause(int limit, int offset) {
    return switch (this) {
      case MYSQL, POSTGRESQL -> " LIMIT " + limit + " OFFSET " + offset;
      case ORACLE, SQLSERVER -> " OFFSET " + offset + " ROWS FETCH NEXT " + limit + " ROWS ONLY";
    };
  }

  String lockSql(String table, String id, String columns) {
    return lockSqlWhere(table, id + " = ?", columns);
  }

  String lockSqlWhere(String table, String predicate, String columns) {
    return "SELECT "
        + columns
        + " FROM "
        + table
        + (this == SQLSERVER ? " WITH (UPDLOCK, ROWLOCK)" : "")
        + " WHERE "
        + predicate
        + (this == SQLSERVER ? "" : " FOR UPDATE");
  }

  /** Only store-owned expressions can be part of an exact text comparison. */
  public enum TextColumn {
    HELD_BY_NODE("held_by_node"),
    LOCK_NAME("lock_name"),
    OWNER_NODE("owner_node"),
    NODE_ID("node_id"),
    PERMIT_NODE_ID("p.node_id"),
    PICKED_BY("picked_by");

    private final String sql;

    TextColumn(String sql) {
      this.sql = sql;
    }
  }

  /** A predicate and its ordered native parameters, reusable across statements. */
  public static final class ExactText {
    private final String sql;
    private final List<Object> parameters;

    private ExactText(String sql, List<Object> parameters) {
      this.sql = sql;
      this.parameters = List.copyOf(parameters);
    }

    public String sql() {
      return sql;
    }

    public List<Object> parameters() {
      return parameters;
    }

    /** Binds starting at the given position and returns the next free position. */
    public int bind(Query query, int position) {
      return bindParameters(query, position, parameters);
    }
  }

  public ExactText exactTextKey(TextColumn column, String key) {
    return new ExactText(exactTextKey(column.sql), exactTextKeyParameters(List.of(key)));
  }

  public ExactText exactTextKeys(TextColumn column, List<String> keys) {
    var snapshot = List.copyOf(keys);
    if (snapshot.isEmpty()) throw new IllegalArgumentException("Expected at least one text key");
    return new ExactText(
        exactTextKeys(column.sql, snapshot.size()), exactTextKeyParameters(snapshot));
  }

  // Retained for callers migrating from separate SQL and binding steps.
  /** Keeps the indexed equality and rejects a different trailing-space spelling. */
  public String exactTextKey(String column) {
    return switch (this) {
      case MYSQL -> column + " = ? AND OCTET_LENGTH(" + column + ") = ?";
      case SQLSERVER -> column + " = ? AND DATALENGTH(" + column + ") = ?";
      default -> column + " = ?";
    };
  }

  /** Compares stored text columns without trailing-space aliases. */
  public String exactTextColumnMatch(String left, String right) {
    String equality = left + " = " + right;
    return switch (this) {
      case MYSQL -> equality + " AND OCTET_LENGTH(" + left + ") = OCTET_LENGTH(" + right + ")";
      case SQLSERVER -> equality + " AND DATALENGTH(" + left + ") = DATALENGTH(" + right + ")";
      default -> equality;
    };
  }

  /** Groups stored text without merging trailing-space spellings. */
  String exactTextGrouping(String column) {
    return switch (this) {
      case MYSQL -> column + ", OCTET_LENGTH(" + column + ")";
      case SQLSERVER -> column + ", DATALENGTH(" + column + ")";
      default -> column;
    };
  }

  /** Binds the text key and the extra length on dialects with padded equality. */
  public int bindExactTextKey(Query query, int parameter, String key) {
    return bindExactTextKeys(query, parameter, Collections.singletonList(key));
  }

  /** Matches a nonempty set of exact stored text keys. */
  public String exactTextKeys(String column, int count) {
    if (hasPaddedEquality()) {
      return "("
          + String.join(" OR ", Collections.nCopies(count, "(" + exactTextKey(column) + ")"))
          + ")";
    }
    return column + " IN (" + String.join(",", Collections.nCopies(count, "?")) + ")";
  }

  public int bindExactTextKeys(Query query, int parameter, List<String> keys) {
    return bindParameters(query, parameter, exactTextKeyParameters(keys));
  }

  private static int bindParameters(Query query, int parameter, List<Object> values) {
    for (Object value : values) {
      query.setParameter(parameter++, value);
    }
    return parameter;
  }

  public List<Object> exactTextKeyParameters(List<String> keys) {
    var parameters = new ArrayList<Object>();
    for (String key : keys) {
      parameters.add(key);
      if (hasPaddedEquality()) parameters.add(textKeyLength(key));
    }
    return parameters;
  }

  private boolean hasPaddedEquality() {
    return this == MYSQL || this == SQLSERVER;
  }

  private int textKeyLength(String key) {
    return this == MYSQL
        ? key.getBytes(StandardCharsets.UTF_8).length
        : key.length() * Character.BYTES;
  }
}
