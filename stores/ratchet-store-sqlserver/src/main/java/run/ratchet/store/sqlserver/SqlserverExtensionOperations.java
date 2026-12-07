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
package run.ratchet.store.sqlserver;

import static run.ratchet.store.util.ExtensionValidation.escapeLike;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.query.internal.SqlserverPropertyValue;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlExtensionStatements;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.store.util.JobEncryption;

/** SQL Server statements for job properties and extension state. */
final class SqlserverExtensionOperations extends SqlExtensionStatements {
  SqlserverExtensionOperations(SqlserverStoreContext ctx) {
    super(ctx, SqlDialectCodec.SQLSERVER);
  }

  @Override
  protected void putProperty(UUID jobId, String key, String value) {
    // language=SQL Server
    String sql =
        """
        MERGE scheduler_job_properties AS t
        USING (VALUES (?, ?, CONVERT(NVARCHAR(MAX), ?))) AS s(job_id, property_key, value)
          ON t.job_id = s.job_id AND t.property_key = s.property_key
        WHEN MATCHED THEN UPDATE SET t.value = s.value
        WHEN NOT MATCHED THEN INSERT (job_id, property_key, value)
          VALUES (s.job_id, s.property_key, s.value);
        """;
    NativeQueries.create(ctx.em(), sql)
        .setParameter(1, UuidByteArrayConverter.toBytes(jobId))
        .setParameter(2, key)
        .setParameter(3, SqlserverPropertyValue.parameter(value))
        .executeUpdate();
  }

  @Override
  protected String prefixPattern(String prefix) {
    return escapeLike(prefix).replace("[", "\\[") + "%";
  }

  @Override
  protected int insertClaimState(UUID jobId, String namespace, String stored, boolean active) {
    // language=SQL Server
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        SELECT ?, ?, ?, ?, ?, 0, ?
        WHERE NOT EXISTS (SELECT 1 FROM scheduler_job_extension_state s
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
        .setParameter(8, namespace)
        .executeUpdate();
  }

  @Override
  protected int insertFencedState(
      UUID jobId, String namespace, String stored, boolean active, long expectedClaimSeq) {
    // language=SQL Server
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        SELECT ?, ?, ?, ?, ?, 0, ?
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
}
