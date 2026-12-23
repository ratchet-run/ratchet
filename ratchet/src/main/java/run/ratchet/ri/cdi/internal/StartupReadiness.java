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
package run.ratchet.ri.cdi.internal;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.spi.Bean;
import jakarta.enterprise.inject.spi.BeanManager;
import jakarta.inject.Inject;
import java.util.concurrent.TimeUnit;
import org.jboss.logging.Logger;
import run.ratchet.store.internal.EntityManagerProviderProbe;
import run.ratchet.store.spi.RatchetEntityManagerProvider;

/** Checks component injection without putting a partially initialized provider in a CDI scope. */
@ApplicationScoped
public class StartupReadiness {
  private static final Logger log = Logger.getLogger(StartupReadiness.class);
  @Inject BeanManager beanManager;
  private Long lastUnavailable;

  // A web module can be ready immediately after the library event failed its check. Only
  // submissions share a negative result, to limit repeated injection attempts during a burst.
  synchronized boolean isReadyForSubmission() {
    if (lastUnavailable != null
        && System.nanoTime() - lastUnavailable < TimeUnit.SECONDS.toNanos(1)) {
      return false;
    }
    boolean ready = isReady();
    lastUnavailable = ready ? null : System.nanoTime();
    return ready;
  }

  public synchronized boolean isReady() {
    Bean<?> bean;
    try {
      bean = beanManager.resolve(beanManager.getBeans(RatchetEntityManagerProvider.class));
    } catch (AmbiguousResolutionException ambiguous) {
      log.debug("Ready to start. The store will report ambiguous entity manager providers.");
      return true;
    }
    if (bean == null) {
      log.debug("Ready to start. No entity manager provider is installed.");
      return true;
    }
    Class<?> type = bean.getBeanClass();
    if (!RatchetEntityManagerProvider.class.isAssignableFrom(type)) {
      log.debugf("Ready to start. %s produces a provider or is a synthetic bean.", type.getName());
      return true;
    }
    // A dependent provider can get its persistence context through a dependent helper.
    if (bean.getScope() != Dependent.class
        && !EntityManagerProviderProbe.needsComponentEnvironment(type)) {
      log.debugf("Ready to start. %s has no component injection points.", type.getName());
      return true;
    }
    return checkProvider(bean);
  }

  private <T> boolean checkProvider(Bean<T> bean) {
    String name = bean.getBeanClass().getName();
    var context = beanManager.createCreationalContext(bean);
    T instance;
    try {
      instance = bean.create(context);
    } catch (RuntimeException failure) {
      context.release();
      log.debugf(failure, "Waiting for component injection. Could not create %s.", name);
      return false;
    }
    try {
      if (!EntityManagerProviderProbe.hasPersistenceContext(
          (RatchetEntityManagerProvider) instance)) {
        log.debugf("Waiting for component injection. %s returned no EntityManager.", name);
        return false;
      }
      log.debugf("Ready to start. The persistence context from %s is available.", name);
      return true;
    } catch (RuntimeException failure) {
      log.debugf(failure, "Waiting for the persistence context from %s.", name);
      return false;
    } finally {
      bean.destroy(instance, context);
    }
  }
}
