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
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import java.util.function.BiConsumer;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.RecurringJobRows;

/** Writes recurring definitions within the store caller's transaction. */
public abstract class SqlRecurringDefinitionWrites implements RecurringJobStore {
  private final AbstractSqlStoreContext context;
  private final SqlDialectCodec codec;
  private final String insertSql;
  private final String updateSql;
  private final BiConsumer<String, UUID> reserveBusinessKey;

  protected SqlRecurringDefinitionWrites(
      AbstractSqlStoreContext context,
      SqlDialectCodec codec,
      String insertSql,
      String updateSql,
      BiConsumer<String, UUID> reserveBusinessKey) {
    this.context = context;
    this.codec = codec;
    this.insertSql = insertSql;
    this.updateSql = updateSql;
    this.reserveBusinessKey = reserveBusinessKey;
  }

  @Override
  public final UUID createRecurring(RecurringJobDefinition definition) {
    Instant created = definition.createdAt() != null ? definition.createdAt() : Instant.now();
    boolean active = JobEncryption.activeFor(definition.encryptedPayload());
    Query query = NativeQueries.create(context.em(), insertSql);
    int parameter = 1;
    query.setParameter(parameter++, codec.uuid(definition.id()));
    query.setParameter(parameter++, definition.priority());
    query.setParameter(parameter++, definition.maxRetries());
    query.setParameter(
        parameter++,
        definition.backoffPolicy() != null ? definition.backoffPolicy().name() : "NONE");
    query.setParameter(parameter++, definition.backoffParamMs());
    query.setParameter(parameter++, definition.timeoutSec());
    query.setParameter(parameter++, definition.cronExpr());
    query.setParameter(parameter++, definition.zoneId() != null ? definition.zoneId() : "UTC");
    query.setParameter(parameter++, Timestamp.from(definition.nextFire()));
    query.setParameter(parameter++, definition.paused());
    query.setParameter(
        parameter++, definition.pausedAt() != null ? Timestamp.from(definition.pausedAt()) : null);
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.payload(), active, ProtectedSurface.PAYLOAD_ARGS, definition.id()));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onSuccessPayload(),
            active,
            ProtectedSurface.ON_SUCCESS_PAYLOAD,
            definition.id()));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onFailurePayload(),
            active,
            ProtectedSurface.ON_FAILURE_PAYLOAD,
            definition.id()));
    query.setParameter(parameter++, definition.businessKey());
    query.setParameter(parameter++, definition.resourceName());
    query.setParameter(parameter++, definition.executionTarget());
    query.setParameter(parameter++, Timestamp.from(created));
    query.setParameter(parameter++, definition.callerPrincipal());
    query.setParameter(parameter++, active);
    query.setParameter(parameter++, definition.misfirePolicy().action().name());
    query.setParameter(parameter, definition.misfirePolicy().maxCatchUpExecutions());
    try {
      query.executeUpdate();
      if (definition.businessKey() != null) {
        reserveBusinessKey.accept(definition.businessKey(), definition.id());
      }
    } catch (RuntimeException e) {
      if (context.constraintDetector().isDuplicateBusinessKey(e)) {
        throw new RatchetTransientStoreException(
            "Active business key in use for recurring master " + definition.id(), e);
      }
      throw e;
    }
    return definition.id();
  }

  @Override
  public final boolean updateRecurring(UUID id, RecurringJobDefinition definition) {
    boolean active = JobEncryption.activeFor(definition.encryptedPayload());
    Query query = NativeQueries.create(context.em(), updateSql);
    int parameter = 1;
    query.setParameter(parameter++, definition.priority());
    query.setParameter(parameter++, definition.maxRetries());
    query.setParameter(
        parameter++,
        definition.backoffPolicy() != null ? definition.backoffPolicy().name() : "NONE");
    query.setParameter(parameter++, definition.backoffParamMs());
    query.setParameter(parameter++, definition.timeoutSec());
    query.setParameter(parameter++, definition.cronExpr());
    query.setParameter(parameter++, definition.zoneId() != null ? definition.zoneId() : "UTC");
    query.setParameter(parameter++, Timestamp.from(definition.nextFire()));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.payload(), active, ProtectedSurface.PAYLOAD_ARGS, id));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onSuccessPayload(), active, ProtectedSurface.ON_SUCCESS_PAYLOAD, id));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onFailurePayload(), active, ProtectedSurface.ON_FAILURE_PAYLOAD, id));
    query.setParameter(parameter++, definition.resourceName());
    query.setParameter(parameter++, definition.executionTarget());
    query.setParameter(parameter++, active);
    query.setParameter(parameter++, definition.misfirePolicy().action().name());
    query.setParameter(parameter++, definition.misfirePolicy().maxCatchUpExecutions());
    query.setParameter(parameter, codec.uuid(id));
    return query.executeUpdate() > 0;
  }
}
