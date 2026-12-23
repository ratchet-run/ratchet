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

import jakarta.annotation.Resource;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import jakarta.persistence.PersistenceUnit;
import java.lang.reflect.AnnotatedElement;
import run.ratchet.store.spi.RatchetEntityManagerProvider;

/**
 * Checks whether an entity manager provider can reach its persistence context. The engine uses it
 * during startup, so that the JPA API stays inside the store modules.
 */
public final class EntityManagerProviderProbe {
  private EntityManagerProviderProbe() {}

  /**
   * Returns whether the provider class, or a superclass, has a member that only a Jakarta EE
   * component environment injects.
   */
  public static boolean needsComponentEnvironment(Class<?> providerType) {
    for (Class<?> current = providerType; current != null; current = current.getSuperclass()) {
      for (var field : current.getDeclaredFields()) {
        if (requiresInjection(field)) return true;
      }
      for (var method : current.getDeclaredMethods()) {
        if (requiresInjection(method)) return true;
      }
    }
    return false;
  }

  /**
   * Returns false when the provider returns no {@code EntityManager}. Throws when the server
   * injected a wrapper that cannot resolve its persistence unit yet.
   */
  public static boolean hasPersistenceContext(RatchetEntityManagerProvider provider) {
    EntityManager em = provider.getEntityManager();
    if (em == null) return false;
    em.getEntityManagerFactory();
    return true;
  }

  private static boolean requiresInjection(AnnotatedElement member) {
    if (member.isAnnotationPresent(PersistenceContext.class)
        || member.isAnnotationPresent(PersistenceUnit.class)
        || member.isAnnotationPresent(Resource.class)) return true;
    // CDI deployments do not have to include the EJB API.
    for (var annotation : member.getDeclaredAnnotations()) {
      if (annotation.annotationType().getName().equals("jakarta.ejb.EJB")) return true;
    }
    return false;
  }
}
