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
package run.ratchet.store.postgresql;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlExtensionStatements;
import run.ratchet.store.util.JobEncryption;

/** PostgreSQL statements for job properties and extension state. */
final class PostgresqlExtensionOperations extends SqlExtensionStatements {
  PostgresqlExtensionOperations(PostgresqlStoreContext ctx) {
    super(ctx, SqlDialectCodec.POSTGRESQL);
  }

  @Override
  protected void putProperty(UUID jobId, String key, String value) {
    // language=PostgreSQL
    String sql =
        """
        INSERT INTO scheduler_job_properties (job_id, property_key, value)
        VALUES (?, ?, ?)
        ON CONFLICT (job_id, property_key) DO UPDATE SET value = EXCLUDED.value
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, jobId)
        .setParameter(2, key)
        .setParameter(3, value)
        .executeUpdate();
  }

  @Override
  protected int insertClaimState(UUID jobId, String namespace, String stored, boolean active) {
    // language=PostgreSQL
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        VALUES (?, ?, ?, ?, ?, 0, ?)
        ON CONFLICT (job_id, namespace) DO NOTHING
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, jobId)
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
    // language=PostgreSQL
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        SELECT ?, ?, ?, ?, ?, 0, ?
        WHERE EXISTS (SELECT 1 FROM scheduler_job_queue q
                      WHERE q.job_id = ? AND q.claim_seq = ? AND q.status = 'RUNNING')
        ON CONFLICT (job_id, namespace) DO NOTHING
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, jobId)
        .setParameter(2, namespace)
        .setParameter(3, stored)
        .setParameter(4, active)
        .setParameter(5, JobEncryption.keyId(active))
        .setParameter(6, Timestamp.from(Instant.now()))
        .setParameter(7, jobId)
        .setParameter(8, expectedClaimSeq)
        .executeUpdate();
  }
}
