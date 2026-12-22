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
import run.ratchet.api.Nullable;

/** Brings managed entities in line with rows that native statements wrote. */
public final class ManagedEntities {
  private ManagedEntities() {}

  /**
   * Refreshes the instance that this persistence context manages for a row a native statement just
   * wrote. Without the refresh, that instance keeps the values and version it had before the write.
   *
   * <p>The lookup uses {@code getReference}. Hibernate returns the managed instance or, when there
   * is none, an uninitialized proxy without running a statement. That proxy is detached again, as
   * the store's other native writes detach what {@code getReference} returns, so later reads in the
   * transaction get plain entities. An uninitialized reference that the caller already held is
   * detached too. EclipseLink returns an id-only instance when its entities are woven. Without
   * weaving its {@code getReference} reads the row, so there the lookup costs one read and the
   * refresh another, and the row stays managed afterwards. The refresh takes no lock.
   *
   * @param em the entity manager that ran the native statement
   * @param type the entity class
   * @param id the identifier of the row
   * @param <T> the entity type
   * @return the refreshed instance, or {@code null} when the lookup found no loaded instance
   */
  public static <T> @Nullable T refreshManaged(EntityManager em, Class<T> type, Object id) {
    T reference = em.getReference(type, id);
    if (!em.getEntityManagerFactory().getPersistenceUnitUtil().isLoaded(reference)) {
      em.detach(reference);
      return null;
    }
    em.refresh(reference);
    return reference;
  }
}
