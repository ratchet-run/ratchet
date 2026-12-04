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

import static run.ratchet.store.util.ExtensionValidation.escapeLike;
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
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.sql.SqlOperations;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.store.util.PropertyValueSupport;
import run.ratchet.store.util.RowValues;

/**
 * Oracle implementation of {@link JobPropertyStore} and {@link JobStateStore}.
 *
 * <p>Property values are plaintext by design (indexed for the query layer). Extension-state blobs
 * follow the owning job's encryption opt-in or the deployment-wide switch: when active, the {@code
 * state} column holds a ciphertext frame bound to {@code (job_id, namespace)}; otherwise plaintext
 * with {@code encrypted_state = FALSE}.
 */
final class OracleExtensionOperations implements SqlOperations.Extensions {

  private final OracleStoreContext ctx;

  OracleExtensionOperations(OracleStoreContext ctx) {
    this.ctx = ctx;
  }

  @Override
  public void putProperty(UUID jobId, String key, String value) {
    requireKey(key);
    requireValue(value);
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
  public Optional<String> getProperty(UUID jobId, String key) {
    requireKey(key);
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
  public Map<String, String> getPropertiesByPrefix(UUID jobId, String prefix) {
    if (prefix == null) {
      throw new IllegalArgumentException("prefix must not be null");
    }
    // language=Oracle
    String sql =
        """
        SELECT property_key, value, value_is_empty
        FROM scheduler_job_properties
        WHERE job_id = ? AND property_key LIKE ? ESCAPE '\\'
        ORDER BY property_key
        """;
    @SuppressWarnings("unchecked")
    List<Object[]> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidRawConverter.toBytes(jobId))
            .setParameter(2, escapeLike(prefix) + "%")
            .getResultList();
    Map<String, String> result = new LinkedHashMap<>();
    for (Object[] row : rows) {
      String value = PropertyValueSupport.readMarkedValue(row[1], row[2]);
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
      // language=Oracle
      String sql =
          """
          SELECT state, version
          FROM scheduler_job_extension_state
          WHERE job_id = ? AND namespace = ?
          """;
      @SuppressWarnings("unchecked")
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, UuidRawConverter.toBytes(jobId))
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
      payload = encryptedPayload(jobId);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("init job state", e);
    }
    boolean encryptedPayload =
        payload.orElseThrow(
            () -> new IllegalStateException("no job " + jobId + " for extension state"));
    boolean active = JobEncryption.activeFor(encryptedPayload);
    String stored = encryptState(jobId, namespace, initialState, active);
    // language=Oracle
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        VALUES (?, ?, ?, ?, ?, 0, ?)
        """;
    try {
      NativeQueries.create(ctx.em(), sql)
          .setParameter(1, UuidRawConverter.toBytes(jobId))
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
      Optional<Boolean> encryptedPayload = encryptedPayload(jobId);
      if (encryptedPayload.isEmpty()) {
        return false;
      }
      boolean active = JobEncryption.activeFor(encryptedPayload.get());
      String stored = encryptState(jobId, namespace, newState, active);
      // language=Oracle
      String sql =
          """
          UPDATE scheduler_job_extension_state
          SET state = ?, encrypted_state = ?, encryption_key_id = ?,
              version = version + 1, updated_at = ?
          WHERE job_id = ? AND namespace = ? AND version = ?
          """;
      int updated =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, stored)
              .setParameter(2, active)
              .setParameter(3, JobEncryption.keyId(active))
              .setParameter(4, Timestamp.from(Instant.now()))
              .setParameter(5, UuidRawConverter.toBytes(jobId))
              .setParameter(6, namespace)
              .setParameter(7, expectedVersion)
              .executeUpdate();
      return updated > 0;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("update job state", e);
    }
  }

  public StateWriteResult writeClaimState(
      UUID jobId, String namespace, String initialState, Integer expectedVersion) {
    Optional<Boolean> encryptedPayload = encryptedPayload(jobId);
    if (encryptedPayload.isEmpty()) {
      return StateWriteResult.SUPERSEDED;
    }
    boolean active = JobEncryption.activeFor(encryptedPayload.get());
    String stored = encryptState(jobId, namespace, initialState, active);
    if (expectedVersion != null) {
      // language=Oracle
      String sql =
          """
          UPDATE scheduler_job_extension_state
          SET state = ?, encrypted_state = ?, encryption_key_id = ?,
              version = version + 1, updated_at = ?
          WHERE job_id = ? AND namespace = ? AND version = ?
          """;
      try {
        int updated =
            NativeQueries.create(ctx.em(), sql)
                .setParameter(1, stored)
                .setParameter(2, active)
                .setParameter(3, JobEncryption.keyId(active))
                .setParameter(4, Timestamp.from(Instant.now()))
                .setParameter(5, UuidRawConverter.toBytes(jobId))
                .setParameter(6, namespace)
                .setParameter(7, expectedVersion)
                .executeUpdate();
        return updated == 1 ? StateWriteResult.UPDATED : StateWriteResult.VERSION_CONFLICT;
      } catch (RuntimeException e) {
        throw ctx.translateTransientStoreException("update claim state", e);
      }
    }
    // language=Oracle
    String sql =
        """
        INSERT INTO scheduler_job_extension_state
          (job_id, namespace, state, encrypted_state, encryption_key_id, version, updated_at)
        SELECT ?, ?, EMPTY_CLOB(), ?, ?, 0, ? FROM DUAL
        WHERE NOT EXISTS (SELECT 1 FROM scheduler_job_extension_state s
                          WHERE s.job_id = ? AND s.namespace = ?)
        """;
    try {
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
      if (inserted == 0) {
        return StateWriteResult.VERSION_CONFLICT;
      }
      // Bind the CLOB only in plain UPDATE SET. The guarded insert and payload update share
      // the caller's REQUIRED transaction, so the empty locator is never published separately.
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
      Optional<Boolean> encryptedPayload = encryptedPayload(jobId);
      if (encryptedPayload.isEmpty()) {
        return StateWriteResult.SUPERSEDED;
      }
      boolean active = JobEncryption.activeFor(encryptedPayload.get());
      String stored = encryptState(jobId, namespace, initialState, active);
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
      try {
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
        if (inserted == 0) {
          return classifyStateWrite(jobId, expectedClaimSeq);
        }
        // Bind the CLOB only in plain UPDATE SET. The guarded insert and payload update share
        // the caller's REQUIRED transaction, so the empty locator is never published separately.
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
      Optional<Boolean> encryptedPayload = encryptedPayload(jobId);
      if (encryptedPayload.isEmpty()) {
        return StateWriteResult.SUPERSEDED;
      }
      boolean active = JobEncryption.activeFor(encryptedPayload.get());
      String stored = encryptState(jobId, namespace, newState, active);
      // language=Oracle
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
              .setParameter(5, UuidRawConverter.toBytes(jobId))
              .setParameter(6, namespace)
              .setParameter(7, expectedVersion)
              .setParameter(8, UuidRawConverter.toBytes(jobId))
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
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidRawConverter.toBytes(jobId))
            .getResultList();
    if (rows.isEmpty()) {
      return StateWriteResult.SUPERSEDED;
    }
    Object[] row = rows.get(0);
    return ((Number) row[0]).longValue() == expectedClaimSeq && "RUNNING".equals(row[1])
        ? StateWriteResult.VERSION_CONFLICT
        : StateWriteResult.SUPERSEDED;
  }

  private String encryptState(UUID jobId, String namespace, String state, boolean active) {
    return PayloadEncryptor.encryptValue(
        state, active, EncryptionTarget.extensionState(jobId, namespace));
  }

  private Optional<Boolean> encryptedPayload(UUID jobId) {
    String sql =
        """
        SELECT encrypted_payload
        FROM scheduler_job
        WHERE job_id = ?
        """;
    @SuppressWarnings("unchecked")
    List<Object> rows =
        NativeQueries.create(ctx.em(), sql)
            .setParameter(1, UuidRawConverter.toBytes(jobId))
            .getResultList();
    return rows.isEmpty() ? Optional.empty() : Optional.of(RowValues.booleanOrFalse(rows.get(0)));
  }
}
