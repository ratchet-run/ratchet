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

import static run.ratchet.store.util.ExtensionValidation.escapeLike;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.RowValues;

/** Native statements and locking reads for job properties and extension state. */
public abstract class SqlExtensionStatements {
  protected final AbstractSqlStoreContext ctx;
  final SqlDialectCodec codec;

  protected SqlExtensionStatements(AbstractSqlStoreContext ctx, SqlDialectCodec codec) {
    this.ctx = ctx;
    this.codec = codec;
  }

  protected abstract void putProperty(UUID jobId, String key, String value);

  /** Inserts after the composite has locked and verified the current claim. */
  protected abstract int insertClaimState(
      UUID jobId, String namespace, String stored, boolean active);

  /** Checks the claim sequence in the insert statement. */
  protected abstract int insertFencedState(
      UUID jobId, String namespace, String stored, boolean active, long expectedClaimSeq);

  protected Optional<String> getProperty(UUID jobId, String key) {
    // language=SQL
    String sql =
        """
        SELECT value
        FROM scheduler_job_properties
        WHERE job_id = ? AND property_key = ?
        """;
    @SuppressWarnings("unchecked")
    List<Object> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, codec.uuid(jobId))
            .setParameter(2, key)
            .getResultList();
    if (rows.isEmpty()) {
      return Optional.empty();
    }
    return Optional.ofNullable(RowValues.stringOrNull(rows.get(0)));
  }

  protected String prefixSql() {
    // language=SQL
    return """
    SELECT property_key, value
    FROM scheduler_job_properties
    WHERE job_id = ? AND property_key LIKE ? ESCAPE '\\'
    ORDER BY property_key
    """;
  }

  protected String prefixPattern(String prefix) {
    return escapeLike(prefix) + "%";
  }

  @SuppressWarnings("unchecked")
  final List<Object[]> propertiesByPrefix(UUID jobId, String prefix) {
    return NativeQueries.create(ctx.em(), prefixSql())
        .setParameter(1, codec.uuid(jobId))
        .setParameter(2, prefixPattern(prefix))
        .getResultList();
  }

  protected String prefixValue(Object[] row) {
    return RowValues.stringOrNull(row[1]);
  }

  protected final Optional<Boolean> encryptedPayload(UUID jobId) {
    String sql =
        """
        SELECT encrypted_payload
        FROM scheduler_job
        WHERE job_id = ?
        """;
    @SuppressWarnings("unchecked")
    List<Object> rows =
        NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(jobId)).getResultList();
    return rows.isEmpty() ? Optional.empty() : Optional.of(RowValues.booleanOrFalse(rows.get(0)));
  }

  protected Optional<Boolean> encryptedPayloadForStateWrite(UUID jobId) {
    return encryptedPayload(jobId);
  }

  protected Optional<Boolean> encryptedPayloadForClaimStateWrite(UUID jobId) {
    return encryptedPayload(jobId);
  }
}
