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

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlExtensionStatements;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.PropertyValueSupport;

/** Oracle statements for job properties and extension state. */
final class OracleExtensionOperations extends SqlExtensionStatements {
  OracleExtensionOperations(OracleStoreContext ctx) {
    super(ctx, SqlDialectCodec.ORACLE);
  }

  @Override
  protected void putProperty(UUID jobId, String key, String value) {
    var encodedJobId = UuidRawConverter.toBytes(jobId);
    boolean empty = "".equals(value);
    // Oracle MERGE can take the insert branch after a competing writer commits the key.
    // Ignore only the property primary key, then replace the value in the same transaction.
    // language=Oracle
    String insertSql =
        """
        INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(scheduler_job_properties (job_id, property_key)) */
        INTO scheduler_job_properties (job_id, property_key, value, value_is_empty)
        VALUES (?, ?, ?, ?)
        """;
    int inserted =
        NativeQueries.create(ctx.em(), insertSql)
            .setParameter(1, encodedJobId)
            .setParameter(2, key)
            .setParameter(3, value)
            .setParameter(4, empty)
            .executeUpdate();
    if (inserted != 0) {
      return;
    }

    // language=Oracle
    String updateSql =
        """
        UPDATE scheduler_job_properties SET value = ?, value_is_empty = ?
        WHERE job_id = ? AND property_key = ?
        """;
    int updated =
        NativeQueries.create(ctx.em(), updateSql)
            .setParameter(1, value)
            .setParameter(2, empty)
            .setParameter(3, encodedJobId)
            .setParameter(4, key)
            .executeUpdate();
    if (updated == 0) {
      throw new IllegalStateException(
          "Property '" + key + "' for job " + jobId + " was removed during replacement");
    }
  }

  @Override
  protected Optional<String> getProperty(UUID jobId, String key) {
    // language=Oracle
    String sql =
        """
        SELECT value, value_is_empty
        FROM scheduler_job_properties
        WHERE job_id = ? AND property_key = ?
        """;
    @SuppressWarnings("unchecked")
    List<Object[]> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidRawConverter.toBytes(jobId))
            .setParameter(2, key)
            .getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    Object[] row = rows.get(0);
    return Optional.ofNullable(PropertyValueSupport.readMarkedValue(row[0], row[1]));
  }

  @Override
  protected String prefixSql() {
    // language=Oracle
    return """
    SELECT property_key, value, value_is_empty
    FROM scheduler_job_properties
    WHERE job_id = ? AND property_key LIKE ? ESCAPE '\\'
    ORDER BY property_key
    """;
  }

  @Override
  protected String prefixValue(Object[] row) {
    return PropertyValueSupport.readMarkedValue(row[1], row[2]);
  }

  @Override
  protected int insertClaimState(UUID jobId, String namespace, String stored, boolean active) {
    // language=Oracle
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        SELECT ?, ?, EMPTY_CLOB(), ?, ?, 0, ? FROM DUAL
        WHERE NOT EXISTS (SELECT 1 FROM scheduler_job_extension_state s
                          WHERE s.job_id = ? AND s.namespace = ?)
        """;
    int inserted =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidRawConverter.toBytes(jobId))
            .setParameter(2, namespace)
            .setParameter(3, active)
            .setParameter(4, JobEncryption.keyId(active))
            .setParameter(5, Timestamp.from(Instant.now()))
            .setParameter(6, UuidRawConverter.toBytes(jobId))
            .setParameter(7, namespace)
            .executeUpdate();
    if (inserted != 0) {
      writeClob(jobId, namespace, stored);
    }
    return inserted;
  }

  @Override
  protected int insertFencedState(
      UUID jobId, String namespace, String stored, boolean active, long expectedClaimSeq) {
    // language=Oracle
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        SELECT ?, ?, EMPTY_CLOB(), ?, ?, 0, ? FROM DUAL
        WHERE EXISTS (SELECT 1 FROM scheduler_job_queue q
                      WHERE q.job_id = ? AND q.claim_seq = ? AND q.status = 'RUNNING')
          AND NOT EXISTS (SELECT 1 FROM scheduler_job_extension_state s
                          WHERE s.job_id = ? AND s.namespace = ?)
        """;
    int inserted =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidRawConverter.toBytes(jobId))
            .setParameter(2, namespace)
            .setParameter(3, active)
            .setParameter(4, JobEncryption.keyId(active))
            .setParameter(5, Timestamp.from(Instant.now()))
            .setParameter(6, UuidRawConverter.toBytes(jobId))
            .setParameter(7, expectedClaimSeq)
            .setParameter(8, UuidRawConverter.toBytes(jobId))
            .setParameter(9, namespace)
            .executeUpdate();
    if (inserted != 0) {
      writeClob(jobId, namespace, stored);
    }
    return inserted;
  }

  private void writeClob(UUID jobId, String namespace, String stored) {
    // Bind the CLOB only in plain UPDATE SET. The guarded insert and payload update share
    // the caller's transaction, so the empty locator is never published separately.
    NativeQueries.create(
            ctx.em(),
            """
            UPDATE scheduler_job_extension_state SET state = ?
            WHERE job_id = ? AND namespace = ?
            """)
        .setParameter(1, stored)
        .setParameter(2, UuidRawConverter.toBytes(jobId))
        .setParameter(3, namespace)
        .executeUpdate();
  }
}
