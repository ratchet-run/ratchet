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
package run.ratchet.store.mysql;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlExtensionStatements;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.RowValues;

/** MySQL statements for job properties and extension state. */
final class MysqlExtensionOperations extends SqlExtensionStatements {
  MysqlExtensionOperations(MysqlStoreContext ctx) {
    super(ctx, SqlDialectCodec.MYSQL);
  }

  @Override
  protected void putProperty(UUID jobId, String key, String value) {
    // language=MySQL
    String sql =
        """
        INSERT INTO scheduler_job_properties (job_id, property_key, value)
        VALUES (?, ?, ?)
        ON DUPLICATE KEY UPDATE value = VALUES(value)
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
        .setParameter(2, key)
        .setParameter(3, value)
        .executeUpdate();
  }

  @Override
  protected String prefixSql() {
    // language=MySQL
    return """
    SELECT property_key, value
    FROM scheduler_job_properties
    WHERE job_id = ? AND property_key LIKE ? ESCAPE '\\\\'
    ORDER BY property_key
    """;
  }

  @Override
  protected int insertClaimState(UUID jobId, String namespace, String stored, boolean active) {
    // The queue-row lock already orders this job's writers. NOT EXISTS would take a shared gap
    // lock at REPEATABLE READ, and first writes of different jobs could then deadlock.
    // language=MySQL
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        VALUES (?, ?, ?, ?, ?, 0, ?)
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
        .setParameter(2, namespace)
        .setParameter(3, stored)
        .setParameter(4, active)
        .setParameter(5, JobEncryption.keyId(active))
        .setParameter(6, Timestamp.from(Instant.now()))
        .executeUpdate();
  }

  @Override
  protected int insertFencedState(
      UUID jobId, String namespace, String stored, boolean active, long expectedClaimSeq) {
    // language=MySQL
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        SELECT ?, ?, ?, ?, ?, 0, ? FROM DUAL
        WHERE EXISTS (SELECT 1 FROM scheduler_job_queue q
                      WHERE q.job_id = ? AND q.claim_seq = ? AND q.status = 'RUNNING')
          AND NOT EXISTS (SELECT 1 FROM scheduler_job_extension_state s
                          WHERE s.job_id = ? AND s.namespace = ?)
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
        .setParameter(2, namespace)
        .setParameter(3, stored)
        .setParameter(4, active)
        .setParameter(5, JobEncryption.keyId(active))
        .setParameter(6, Timestamp.from(Instant.now()))
        .setParameter(7, UuidByteArrayConverter.toBytes(jobId))
        .setParameter(8, expectedClaimSeq)
        .setParameter(9, UuidByteArrayConverter.toBytes(jobId))
        .setParameter(10, namespace)
        .executeUpdate();
  }

  @Override
  protected Optional<Boolean> encryptedPayloadForStateWrite(UUID jobId) {
    // Lock queue, then job, then state: the queue-then-job order of cancel and completion. The
    // job lock comes before the state write to avoid FK deadlocks.
    // LOCK IN SHARE MODE, not FOR SHARE: MariaDB rejects FOR SHARE.
    NativeQueries.create(
            ctx.em(), "SELECT 1 FROM scheduler_job_queue WHERE job_id = ? LOCK IN SHARE MODE")
        .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
        .getResultList();
    return encryptedPayloadForClaimStateWrite(jobId);
  }

  @Override
  protected Optional<Boolean> encryptedPayloadForClaimStateWrite(UUID jobId) {
    String sql =
        """
        SELECT encrypted_payload
        FROM scheduler_job
        WHERE job_id = ?
        LOCK IN SHARE MODE
        """;
    @SuppressWarnings("unchecked")
    List<Object> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
            .getResultList();
    return rows.isEmpty() ? Optional.empty() : Optional.of(RowValues.booleanOrFalse(rows.get(0)));
  }
}
