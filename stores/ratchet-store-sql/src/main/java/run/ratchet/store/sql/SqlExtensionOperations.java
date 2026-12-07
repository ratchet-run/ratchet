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

import static run.ratchet.store.util.ExtensionValidation.requireKey;
import static run.ratchet.store.util.ExtensionValidation.requireNamespace;
import static run.ratchet.store.util.ExtensionValidation.requireState;
import static run.ratchet.store.util.ExtensionValidation.requireValue;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.store.util.RowValues;

/** Property and state outcomes shared by the four SQL stores. */
public final class SqlExtensionOperations implements SqlOperations.Extensions {
  private final SqlExtensionStatements statements;
  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;

  public SqlExtensionOperations(SqlExtensionStatements statements) {
    this.statements = statements;
    this.ctx = statements.ctx;
    this.codec = statements.codec;
  }

  @Override
  public void putProperty(UUID jobId, String key, String value) {
    requireKey(key);
    requireValue(value);
    statements.putProperty(jobId, key, value);
  }

  @Override
  public Optional<String> getProperty(UUID jobId, String key) {
    requireKey(key);
    return statements.getProperty(jobId, key);
  }

  @Override
  public Map<String, String> getPropertiesByPrefix(UUID jobId, String prefix) {
    if (prefix == null) {
      throw new IllegalArgumentException("prefix must not be null");
    }
    List<Object[]> rows = statements.propertiesByPrefix(jobId, prefix);
    Map<String, String> result = new LinkedHashMap<>();
    for (Object[] row : rows) {
      String value = statements.prefixValue(row);
      if (value != null) {
        result.put((String) row[0], value);
      }
    }
    return result;
  }

  @Override
  public Optional<VersionedState> getState(UUID jobId, String namespace) {
    requireNamespace(namespace);
    try {
      // language=SQL
      String sql =
          """
          SELECT state, version
          FROM scheduler_job_extension_state
          WHERE job_id = ? AND namespace = ?
          """;
      @SuppressWarnings("unchecked")
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, codec.uuid(jobId))
              .setParameter(2, namespace)
              .getResultList();
      if (rows.isEmpty()) {
        return Optional.empty();
      }
      Object[] row = rows.get(0);
      String stored = RowValues.stringOrNull(row[0]);
      String json =
          PayloadEncryptor.decryptValue(stored, EncryptionTarget.extensionState(jobId, namespace));
      return Optional.of(new VersionedState(json, ((Number) row[1]).intValue()));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("get job state", e);
    }
  }

  @Override
  public void initState(UUID jobId, String namespace, String initialState) {
    requireNamespace(namespace);
    requireState(initialState);
    Optional<Boolean> payload;
    try {
      payload = statements.encryptedPayload(jobId);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("init job state", e);
    }
    boolean encryptedPayload =
        payload.orElseThrow(
            () -> new IllegalStateException("no job " + jobId + " for extension state"));
    boolean active = JobEncryption.activeFor(encryptedPayload);
    String stored = encryptState(jobId, namespace, initialState, active);
    // language=SQL
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        VALUES (?, ?, ?, ?, ?, 0, ?)
        """;
    try {
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, codec.uuid(jobId))
          .setParameter(2, namespace)
          .setParameter(3, stored)
          .setParameter(4, active)
          .setParameter(5, JobEncryption.keyId(active))
          .setParameter(6, Timestamp.from(Instant.now()))
          .executeUpdate();
    } catch (RuntimeException e) {
      if (ctx.constraintDetector().isDuplicateKey(e)) {
        throw new IllegalStateException(
            "extension state already initialized for job " + jobId + " namespace " + namespace, e);
      }
      throw ctx.translateTransientStoreException("init job state", e);
    }
  }

  @Override
  public boolean updateState(UUID jobId, String namespace, String newState, int expectedVersion) {
    requireNamespace(namespace);
    requireState(newState);
    if (expectedVersion < 0) {
      throw new IllegalArgumentException(
          "expectedVersion must be non-negative: " + expectedVersion);
    }
    try {
      Optional<Boolean> encryptedPayload = statements.encryptedPayload(jobId);
      if (encryptedPayload.isEmpty()) {
        return false;
      }
      boolean active = JobEncryption.activeFor(encryptedPayload.get());
      String stored = encryptState(jobId, namespace, newState, active);
      int updated = updateVersion(jobId, namespace, stored, active, expectedVersion);
      return updated > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("update job state", e);
    }
  }

  private int updateVersion(
      UUID jobId, String namespace, String stored, boolean active, int expectedVersion) {
    // language=SQL
    String sql =
        """
        UPDATE scheduler_job_extension_state
        SET state = ?, encrypted_state = ?, encryption_key_id = ?,
            version = version + 1, updated_at = ?
        WHERE job_id = ? AND namespace = ? AND version = ?
        """;
    return NativeQueries.create(ctx.em(), sql)
        .setParameter(1, stored)
        .setParameter(2, active)
        .setParameter(3, JobEncryption.keyId(active))
        .setParameter(4, Timestamp.from(Instant.now()))
        .setParameter(5, codec.uuid(jobId))
        .setParameter(6, namespace)
        .setParameter(7, expectedVersion)
        .executeUpdate();
  }

  @Override
  public StateWriteResult writeClaimState(
      UUID jobId, String namespace, String initialState, Integer expectedVersion) {
    Optional<Boolean> encryptedPayload = statements.encryptedPayloadForClaimStateWrite(jobId);
    if (encryptedPayload.isEmpty()) {
      return StateWriteResult.SUPERSEDED;
    }
    boolean active = JobEncryption.activeFor(encryptedPayload.get());
    String stored = encryptState(jobId, namespace, initialState, active);
    if (expectedVersion != null) {
      try {
        int updated = updateVersion(jobId, namespace, stored, active, expectedVersion);
        return updated == 1 ? StateWriteResult.UPDATED : StateWriteResult.VERSION_CONFLICT;
      } catch (RuntimeException e) {
        throw ctx.translateTransientStoreException("update claim state", e);
      }
    }
    try {
      int inserted = statements.insertClaimState(jobId, namespace, stored, active);
      if (inserted == 0) {
        return StateWriteResult.VERSION_CONFLICT;
      }
      return StateWriteResult.UPDATED;
    } catch (RuntimeException e) {
      if (ctx.constraintDetector().isDuplicateKey(e)) {
        return StateWriteResult.VERSION_CONFLICT;
      }
      throw ctx.translateTransientStoreException("insert claim state", e);
    }
  }

  @Override
  public StateWriteResult initState(
      UUID jobId, String namespace, String initialState, long expectedClaimSeq) {
    requireNamespace(namespace);
    requireState(initialState);
    try {
      Optional<Boolean> encryptedPayload = statements.encryptedPayloadForStateWrite(jobId);
      if (encryptedPayload.isEmpty()) {
        return StateWriteResult.SUPERSEDED;
      }
      boolean active = JobEncryption.activeFor(encryptedPayload.get());
      String stored = encryptState(jobId, namespace, initialState, active);
      try {
        int inserted =
            statements.insertFencedState(jobId, namespace, stored, active, expectedClaimSeq);
        if (inserted == 0) {
          return classifyStateWrite(jobId, expectedClaimSeq);
        }
        return StateWriteResult.UPDATED;
      } catch (RuntimeException e) {
        if (ctx.constraintDetector().isDuplicateKey(e)) {
          return classifyStateWrite(jobId, expectedClaimSeq);
        }
        throw e;
      }
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("init job state", e);
    }
  }

  @Override
  public StateWriteResult updateState(
      UUID jobId, String namespace, String newState, int expectedVersion, long expectedClaimSeq) {
    requireNamespace(namespace);
    requireState(newState);
    if (expectedVersion < 0) {
      throw new IllegalArgumentException(
          "expectedVersion must be non-negative: " + expectedVersion);
    }
    try {
      Optional<Boolean> encryptedPayload = statements.encryptedPayloadForStateWrite(jobId);
      if (encryptedPayload.isEmpty()) {
        return StateWriteResult.SUPERSEDED;
      }
      boolean active = JobEncryption.activeFor(encryptedPayload.get());
      String stored = encryptState(jobId, namespace, newState, active);
      // language=SQL
      String sql =
          """
          UPDATE scheduler_job_extension_state
          SET state = ?, encrypted_state = ?, encryption_key_id = ?,
              version = version + 1, updated_at = ?
          WHERE job_id = ? AND namespace = ? AND version = ?
            AND EXISTS (SELECT 1 FROM scheduler_job_queue q
                        WHERE q.job_id = ? AND q.claim_seq = ? AND q.status = 'RUNNING')
          """;
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, stored)
              .setParameter(2, active)
              .setParameter(3, JobEncryption.keyId(active))
              .setParameter(4, Timestamp.from(Instant.now()))
              .setParameter(5, codec.uuid(jobId))
              .setParameter(6, namespace)
              .setParameter(7, expectedVersion)
              .setParameter(8, codec.uuid(jobId))
              .setParameter(9, expectedClaimSeq)
              .executeUpdate();
      return updated > 0 ? StateWriteResult.UPDATED : classifyStateWrite(jobId, expectedClaimSeq);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("update job state", e);
    }
  }

  private StateWriteResult classifyStateWrite(UUID jobId, long expectedClaimSeq) {
    String sql =
        """
        SELECT claim_seq, status FROM scheduler_job_queue WHERE job_id = ?
        """;
    @SuppressWarnings("unchecked")
    List<Object[]> rows =
        NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(jobId)).getResultList();
    if (rows.isEmpty()) {
      return StateWriteResult.SUPERSEDED;
    }
    Object[] row = rows.get(0);
    return ((Number) row[0]).longValue() == expectedClaimSeq && "RUNNING".equals(row[1])
        ? StateWriteResult.VERSION_CONFLICT
        : StateWriteResult.SUPERSEDED;
  }

  private static String encryptState(UUID jobId, String namespace, String state, boolean active) {
    return PayloadEncryptor.encryptValue(
        state, active, EncryptionTarget.extensionState(jobId, namespace));
  }
}
