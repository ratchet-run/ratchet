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

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.UUID;

/** Native parameter representations and SQL fragments used by the bundled SQL stores. */
public enum SqlDialectCodec {
  MYSQL("NOW(3)", "CAST(? AS JSON)", SqlPartitionSetInsert.MYSQL),
  POSTGRESQL("statement_timestamp()", "CAST(? AS jsonb)", SqlPartitionSetInsert.POSTGRESQL),
  ORACLE("CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS TIMESTAMP)", "?", SqlPartitionSetInsert.ORACLE),
  SQLSERVER("SYSUTCDATETIME()", "?", SqlPartitionSetInsert.SQLSERVER);

  private final String currentTimeSql;
  private final String dependencyPayloadUpdateSql;

  private final SqlPartitionSetInsert partitionSetInsert;

  SqlDialectCodec(
      String currentTimeSql, String payloadParameter, SqlPartitionSetInsert partitionSetInsert) {
    this.partitionSetInsert = partitionSetInsert;
    this.currentTimeSql = currentTimeSql;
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

  String dependencyPayloadUpdateSql() {
    return dependencyPayloadUpdateSql;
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
}
