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
package run.ratchet.spring.boot.autoconfigure;

import java.time.Clock;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import org.springframework.beans.factory.FactoryBean;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.Recurring;
import run.ratchet.ri.cdi.RecurringJobProcessor;
import run.ratchet.ri.cdi.RecurringMethodInvoker;
import run.ratchet.ri.cdi.RecurringMethods;
import run.ratchet.ri.core.internal.ManagedInvocation;
import run.ratchet.ri.core.internal.RecurringAnnotationMaintenanceService;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.spi.InvocationSubmissionService;
import run.ratchet.spi.StartupCoordinator;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.RecurringJobStore;

/**
 * Discovers Spring bean metadata, then delegates validation and persistence to the shared engine.
 */
public final class SpringRecurringDiscovery {
  private final ConfigurableListableBeanFactory beanFactory;
  private final InvocationSubmissionService submissions;
  private final JobStore store;
  private final RecurringAnnotationMaintenanceService maintenance;
  private final RecurringMethodInvoker invoker;
  private final StartupCoordinator startup;
  private final RecurringRegistrationState registration;
  private final RatchetOptions options;
  private final Clock clock;

  public SpringRecurringDiscovery(
      ConfigurableListableBeanFactory beanFactory,
      InvocationSubmissionService submissions,
      JobStore store,
      RecurringAnnotationMaintenanceService maintenance,
      RecurringMethodInvoker invoker,
      StartupCoordinator startup,
      RecurringRegistrationState registration,
      RatchetOptions options,
      Clock clock) {
    this.beanFactory = beanFactory;
    this.submissions = submissions;
    this.store = store;
    this.maintenance = maintenance;
    this.invoker = invoker;
    this.startup = startup;
    this.registration = registration;
    this.options = options;
    this.clock = clock;
  }

  /**
   * Fails for a declaration that can never work. A method that cannot be stored now is tried again
   * on {@code scheduler} and does not fire until then.
   */
  public void register(ScheduledExecutorService scheduler) {
    var types = discover();
    var processor =
        new RecurringJobProcessor(
            submissions,
            store,
            maintenance,
            invoker,
            startup,
            registration,
            options,
            types,
            clock,
            store.capability(RecurringJobStore.class).orElse(null),
            type ->
                SpringBeanResolver.targetType(
                    beanFactory, SpringBeanResolver.selectBeanName(beanFactory, type)));
    processor.validateDeclarations();
    types.forEach(this::validateExposedMethods);
    processor.startRegistration(scheduler);
  }

  private void validateExposedMethods(Class<?> type) {
    String name = SpringBeanResolver.selectBeanName(beanFactory, type);
    Object singleton = beanFactory.getSingleton(name);
    if (singleton == null || singleton instanceof FactoryBean<?>) return;
    RecurringMethods.find(type)
        .forEach(
            (method, recurring) -> {
              if (!recurring.enabled()) return;
              try {
                ManagedInvocation.exposedMethod(method, singleton);
              } catch (NoSuchMethodException failure) {
                throw new IllegalStateException(
                    "Ratchet cannot invoke @Recurring method through its Spring proxy: " + method,
                    failure);
              }
            });
  }

  Set<Class<?>> discover() {
    Set<Class<?>> types = new LinkedHashSet<>();
    for (String name : beanFactory.getBeanDefinitionNames()) {
      if (name.startsWith("scopedTarget.")) continue;
      Class<?> type = SpringBeanResolver.targetType(beanFactory, name);
      if (type == null || type.getName().startsWith("org.springframework.")) continue;
      if (RecurringMethods.find(type).values().stream().anyMatch(Recurring::enabled)) {
        types.add(type);
      }
    }
    return Set.copyOf(types);
  }
}
