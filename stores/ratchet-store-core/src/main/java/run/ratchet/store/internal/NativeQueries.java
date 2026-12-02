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
package run.ratchet.store.internal;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import jakarta.persistence.metamodel.Metamodel;
import java.util.List;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.entity.ResourceLimitEntity;
import run.ratchet.store.entity.ResourcePermitEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;

/** Creates SQL store queries with synchronized spaces for Ratchet's tables. */
public final class NativeQueries {
  private static final String NATIVE_SPACES = "org.hibernate.query.native.spaces";

  // Hibernate resolves entity classes through the persistence unit's mappings. Tables without
  // their own JPA entity, including the partition tables, use their SQL names.
  private static final List<Object> RATCHET_SPACES =
      List.of(
          ArchivedJobEntity.class,
          BatchEntity.class,
          BatchMetricsEntity.class,
          JobEntity.class,
          JobExecutionEntity.class,
          JobLogEntity.class,
          NodeEntity.class,
          ResourceLimitEntity.class,
          ResourcePermitEntity.class,
          WorkflowConditionEntity.class,
          "ratchet_upgrade_check",
          "scheduler_business_key_reservation",
          "scheduler_event_outbox",
          "scheduler_idempotency_key",
          "scheduler_job_extension_state",
          "scheduler_job_properties",
          "scheduler_job_queue",
          "scheduler_job_tag",
          "scheduler_lock",
          "scheduler_partition",
          "scheduler_partition_set",
          "scheduler_recurring_job",
          "scheduler_recurring_job_archive",
          "scheduler_resource_waiter");

  private NativeQueries() {}

  /**
   * Creates a native query with Ratchet's synchronized query spaces.
   *
   * @param em the store's entity manager
   * @param sql the SQL statement
   * @return the native query
   */
  public static Query create(EntityManager em, String sql) {
    return synchronize(em, em.createNativeQuery(sql));
  }

  /**
   * Creates a native query mapped to a result class with Ratchet's synchronized query spaces.
   *
   * @param em the store's entity manager
   * @param sql the SQL statement
   * @param resultClass the class to which rows are mapped
   * @return the native query
   */
  public static Query create(EntityManager em, String sql, Class<?> resultClass) {
    return synchronize(em, em.createNativeQuery(sql, resultClass));
  }

  private static Query synchronize(EntityManager em, Query query) {
    // Some persistence units map only a subset of Ratchet's entities. Resolve the classes
    // only when the provider consumes the hint, so providers that ignore it skip the lookup.
    Iterable<Object> spaces =
        () -> {
          Metamodel metamodel = em.getMetamodel();
          return RATCHET_SPACES.stream()
              .filter(space -> !(space instanceof Class<?> entity) || isMapped(metamodel, entity))
              .iterator();
        };
    query.setHint(NATIVE_SPACES, spaces);
    return query;
  }

  private static boolean isMapped(Metamodel metamodel, Class<?> entity) {
    try {
      metamodel.entity(entity);
      return true;
    } catch (IllegalArgumentException ignored) {
      return false;
    }
  }
}
