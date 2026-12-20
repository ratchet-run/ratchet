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
package run.ratchet.ri.cdi;

import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.parser.CronParser;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Initialized;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.Bean;
import jakarta.enterprise.inject.spi.BeanManager;
import jakarta.inject.Inject;
import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.zone.ZoneRulesException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.jboss.logging.Logger;
import run.ratchet.api.JobOptions;
import run.ratchet.api.JobPriority;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.Recurring;
import run.ratchet.api.RecurringJobBuilder;
import run.ratchet.ri.core.internal.RecurringAnnotationMaintenanceService;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.ri.payload.MethodDescriptors;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.InvocationSubmissionService;
import run.ratchet.spi.JobInvocation;
import run.ratchet.spi.StartupCoordinator;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.RecurringJobStore;

/**
 * Scans CDI beans for {@link Recurring}-annotated methods and registers them as recurring jobs at
 * startup. This node fires only the schedules that it has registered. If the cleanup is turned on,
 * it also deletes stored schedules whose annotations have been removed.
 *
 * @see Recurring
 * @see RecurringMethodValidator
 * @see RecurringAnnotationParser
 * @see RecurringMethodInvoker
 */
@ApplicationScoped
public class RecurringJobProcessor {

  private static final Logger log = Logger.getLogger(RecurringJobProcessor.class);
  private static final String ORPHAN_CLEANUP_ACTION = "recurring-annotation-orphan-cleanup";
  private static final Duration ORPHAN_CLEANUP_LEASE_TTL = Duration.ofMinutes(5);
  private static final long REGISTRATION_RETRY_DELAY_MS = 500;
  private static final long SLOW_RETRY_DELAY_MS = 60_000;
  private static final int FAST_ATTEMPTS = 10;
  private static final Method RECURRING_INVOKE_METHOD = RecurringMethodInvoker.invocationMethod();
  private static final String RECURRING_INVOKE_DESCRIPTOR =
      MethodDescriptors.of(RECURRING_INVOKE_METHOD);

  private static final CronParser CRON_PARSER =
      new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.QUARTZ));

  private final InvocationSubmissionService invocationSubmissionService;
  private final JobBatchStatusStore jobBatchStatusStore;
  private final RecurringAnnotationMaintenanceService recurringAnnotationMaintenanceService;
  private final BeanManager beanManager;
  private final RecurringMethodInvoker methodInvoker;
  private final StartupCoordinator startupCoordinator;
  private final RecurringRegistrationState registrationState;
  private final RatchetOptions options;
  private final Set<Class<?>> discoveredRecurringBeanClasses;
  private final Clock clock;
  private final RecurringJobStore explicitRecurringJobStore;
  private final Function<Class<?>, Class<?>> effectiveBeanClass;

  // Field-injected (not constructor) so direct-construction test/SE paths leave them null and
  // register inline; the CDI-managed bean uses the managed scheduled executor (a post-deployment
  // thread that carries a Jakarta EE component invocation, which @Transactional registration needs)
  // and the store to verify each master committed before declaring registration complete.
  @Inject private ExecutorProvider executorProvider;
  @Inject private Instance<RecurringJobStore> recurringJobStoreInstance;

  // Guarded by this. Each attempt publishes all keys confirmed so far.
  private final Set<String> registeredKeys = new LinkedHashSet<>();
  private List<RecurringMethodRegistration> registrations;
  private int registrationAttempts;
  private boolean undeclaredReported;
  private boolean registrationComplete;
  private boolean cleanupCompleted;
  private List<DeclaredRecurringMethod> declarations;

  /** Ids this node's code declares, also when a method could not be registered: never deleted. */
  private Set<String> declaredJobIds;

  private Instant cleanupCutoff;

  protected RecurringJobProcessor() {
    this.invocationSubmissionService = null;
    this.jobBatchStatusStore = null;
    this.recurringAnnotationMaintenanceService = null;
    this.beanManager = null;
    this.methodInvoker = null;
    this.startupCoordinator = null;
    this.registrationState = null;
    this.options = null;
    this.discoveredRecurringBeanClasses = Set.of();
    this.clock = null;
    this.explicitRecurringJobStore = null;
    this.effectiveBeanClass = Function.identity();
  }

  RecurringJobProcessor(
      InvocationSubmissionService invocationSubmissionService,
      JobBatchStatusStore jobBatchStatusStore,
      RecurringAnnotationMaintenanceService recurringAnnotationMaintenanceService,
      BeanManager beanManager,
      RecurringMethodInvoker methodInvoker,
      StartupCoordinator startupCoordinator,
      RecurringRegistrationState registrationState,
      RatchetOptions options) {
    this(
        invocationSubmissionService,
        jobBatchStatusStore,
        recurringAnnotationMaintenanceService,
        beanManager,
        methodInvoker,
        startupCoordinator,
        registrationState,
        options,
        Clock.systemUTC());
  }

  @Inject
  public RecurringJobProcessor(
      InvocationSubmissionService invocationSubmissionService,
      JobBatchStatusStore jobBatchStatusStore,
      RecurringAnnotationMaintenanceService recurringAnnotationMaintenanceService,
      BeanManager beanManager,
      RecurringMethodInvoker methodInvoker,
      StartupCoordinator startupCoordinator,
      RecurringRegistrationState registrationState,
      RatchetOptions options,
      Clock clock) {
    this(
        invocationSubmissionService,
        jobBatchStatusStore,
        recurringAnnotationMaintenanceService,
        beanManager,
        methodInvoker,
        startupCoordinator,
        registrationState,
        options,
        resolveRecurringBeanClasses(beanManager),
        clock);
  }

  RecurringJobProcessor(
      InvocationSubmissionService invocationSubmissionService,
      JobBatchStatusStore jobBatchStatusStore,
      RecurringAnnotationMaintenanceService recurringAnnotationMaintenanceService,
      BeanManager beanManager,
      RecurringMethodInvoker methodInvoker,
      StartupCoordinator startupCoordinator,
      RecurringRegistrationState registrationState,
      RatchetOptions options,
      Set<Class<?>> discoveredRecurringBeanClasses) {
    this(
        invocationSubmissionService,
        jobBatchStatusStore,
        recurringAnnotationMaintenanceService,
        beanManager,
        methodInvoker,
        startupCoordinator,
        registrationState,
        options,
        discoveredRecurringBeanClasses,
        Clock.systemUTC());
  }

  RecurringJobProcessor(
      InvocationSubmissionService invocationSubmissionService,
      JobBatchStatusStore jobBatchStatusStore,
      RecurringAnnotationMaintenanceService recurringAnnotationMaintenanceService,
      BeanManager beanManager,
      RecurringMethodInvoker methodInvoker,
      StartupCoordinator startupCoordinator,
      RecurringRegistrationState registrationState,
      RatchetOptions options,
      Set<Class<?>> discoveredRecurringBeanClasses,
      Clock clock) {
    this(
        invocationSubmissionService,
        jobBatchStatusStore,
        recurringAnnotationMaintenanceService,
        beanManager,
        methodInvoker,
        startupCoordinator,
        registrationState,
        options,
        discoveredRecurringBeanClasses,
        clock,
        null,
        type -> {
          Bean<?> bean = beanManager.resolve(beanManager.getBeans(type, Any.Literal.INSTANCE));
          return bean == null ? null : bean.getBeanClass();
        });
  }

  private RecurringJobProcessor(
      InvocationSubmissionService invocationSubmissionService,
      JobBatchStatusStore jobBatchStatusStore,
      RecurringAnnotationMaintenanceService recurringAnnotationMaintenanceService,
      BeanManager beanManager,
      RecurringMethodInvoker methodInvoker,
      StartupCoordinator startupCoordinator,
      RecurringRegistrationState registrationState,
      RatchetOptions options,
      Set<Class<?>> discoveredRecurringBeanClasses,
      Clock clock,
      RecurringJobStore recurringJobStore,
      Function<Class<?>, Class<?>> effectiveBeanClass) {
    this.invocationSubmissionService = invocationSubmissionService;
    this.jobBatchStatusStore = jobBatchStatusStore;
    this.recurringAnnotationMaintenanceService = recurringAnnotationMaintenanceService;
    this.beanManager = beanManager;
    this.methodInvoker = methodInvoker;
    this.startupCoordinator = startupCoordinator;
    this.registrationState = registrationState;
    this.options = options;
    this.discoveredRecurringBeanClasses = Set.copyOf(discoveredRecurringBeanClasses);
    this.clock = clock;
    this.explicitRecurringJobStore = recurringJobStore;
    this.effectiveBeanClass = Objects.requireNonNull(effectiveBeanClass);
  }

  RecurringJobProcessor(
      InvocationSubmissionService invocationSubmissionService,
      JobBatchStatusStore jobBatchStatusStore,
      RecurringAnnotationMaintenanceService recurringAnnotationMaintenanceService,
      BeanManager beanManager,
      RecurringMethodInvoker methodInvoker,
      StartupCoordinator startupCoordinator,
      RecurringRegistrationState registrationState) {
    this(
        invocationSubmissionService,
        jobBatchStatusStore,
        recurringAnnotationMaintenanceService,
        beanManager,
        methodInvoker,
        startupCoordinator,
        registrationState,
        RatchetOptions.defaults());
  }

  /** Uses host metadata to identify declarations that resolve to the same bean. */
  public RecurringJobProcessor(
      InvocationSubmissionService submissions,
      JobBatchStatusStore store,
      RecurringAnnotationMaintenanceService maintenance,
      RecurringMethodInvoker invoker,
      StartupCoordinator startup,
      RecurringRegistrationState registration,
      RatchetOptions options,
      Set<Class<?>> types,
      Clock clock,
      RecurringJobStore recurringStore,
      Function<Class<?>, Class<?>> effectiveBeanClass) {
    this(
        submissions,
        store,
        maintenance,
        null,
        invoker,
        startup,
        registration,
        options,
        types,
        clock,
        recurringStore,
        effectiveBeanClass);
  }

  void validateOnStartup(
      @Observes
          @Priority(RatchetRuntimeStart.PRIORITY_RECURRING_VALIDATION)
          @Initialized(ApplicationScoped.class) Object init) {
    if (RatchetRuntimeStart.autoStartDeferred()) return;
    validateDeclarations();
  }

  void validateOnRuntimeStart(
      @Observes @Priority(RatchetRuntimeStart.PRIORITY_RECURRING_VALIDATION)
          RatchetRuntimeStart event) {
    validateDeclarations();
  }

  /**
   * Fails when two enabled methods share an id. Reads bean metadata only: it creates no bean and
   * does not use the store.
   */
  public void validateDeclarations() {
    declarationSnapshot();
  }

  void onStartup(
      @Observes
          @Priority(RatchetRuntimeStart.PRIORITY_RECURRING_REGISTRATION)
          @Initialized(ApplicationScoped.class) Object init) {
    // Deferred on build-time-CDI runtimes (e.g. Quarkus), which run this observer during
    // STATIC_INIT before the EntityManager exists; they drive startup via RatchetRuntimeStart
    // instead.
    if (RatchetRuntimeStart.logIfDeferred(
        log,
        "@Recurring registration deferred pending RatchetRuntimeStart event; if this runtime"
            + " never fires that event, recurring jobs will never register")) {
      return;
    }
    ScheduledExecutorService scheduler = resolveScheduledExecutor();
    if (scheduler == null) {
      // Plain-CDI / SE / unit tests: no managed executor, and the calling thread already carries a
      // usable transaction context, so register inline.
      registerInline();
      return;
    }
    // On a Jakarta EE container the @Initialized(ApplicationScoped) observer can fire before the
    // application's component invocation context is established (notably GlassFish 8, which fires
    // it
    // mid-deployment). Without that context the @Transactional submit path neither starts nor
    // commits a transaction, so on EclipseLink 5 + SQL Server (whose JTA pool pins autocommit off)
    // the recurring-master INSERT is rolled back on connection return and silently lost. Defer
    // registration to the managed scheduled executor, whose tasks run post-deployment with a proper
    // component context, and retry until every master is confirmed committed.
    scheduleDeferredRegistration(scheduler, 0);
  }

  void onRuntimeStart(
      @Observes @Priority(RatchetRuntimeStart.PRIORITY_RECURRING_REGISTRATION)
          RatchetRuntimeStart event) {
    ScheduledExecutorService scheduler = resolveScheduledExecutor();
    if (scheduler == null) {
      registerInline();
      return;
    }
    attemptDeferredRegistration(scheduler, 1);
  }

  private ScheduledExecutorService resolveScheduledExecutor() {
    if (executorProvider == null) {
      return null;
    }
    try {
      return executorProvider.getScheduledExecutor();
    } catch (RuntimeException e) {
      log.warnf(
          e,
          "Managed scheduled executor unavailable for @Recurring registration; registering inline");
      return null;
    }
  }

  private boolean stopped() {
    return registrationState != null && registrationState.isStopped();
  }

  private synchronized void registerInline() {
    if (stopped()) return;
    try {
      if (!registerRecurringJobs()) {
        reportRegistrationFailure(false, null);
      }
    } catch (RuntimeException e) {
      if (!registrationComplete) {
        throw e;
      }
      log.warn(
          "Orphan cleanup abandoned after one inline attempt; no managed executor for retries", e);
    }
  }

  private synchronized void scheduleDeferredRegistration(
      ScheduledExecutorService scheduler, int completedAttempts) {
    if (stopped()) return;
    int attempt = completedAttempts + 1;
    try {
      scheduler.schedule(
          () -> attemptDeferredRegistration(scheduler, attempt),
          attempt <= FAST_ATTEMPTS ? REGISTRATION_RETRY_DELAY_MS : SLOW_RETRY_DELAY_MS,
          TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      if (registrationComplete) {
        log.warnf(
            e,
            "Orphan cleanup abandoned; scheduling rejected for attempt %s/%s",
            attempt,
            FAST_ATTEMPTS);
      } else {
        reportRegistrationFailure(false, e);
      }
      return;
    }
    if (completedAttempts > 0 && completedAttempts % FAST_ATTEMPTS == 0) {
      reportRegistrationFailure(true, null);
    }
  }

  private synchronized void attemptDeferredRegistration(
      ScheduledExecutorService scheduler, int attempt) {
    if (stopped()) return;
    try {
      if (registerRecurringJobs()) {
        return;
      }
      log.infof("@Recurring registration not yet complete (attempt %s)", attempt);
    } catch (RuntimeException e) {
      if (registrationComplete) {
        log.warnf(e, "Orphan cleanup attempt %s/%s failed", attempt, FAST_ATTEMPTS);
      } else {
        log.logf(
            attempt <= FAST_ATTEMPTS ? Logger.Level.WARN : Logger.Level.DEBUG,
            e,
            "@Recurring registration attempt %s failed",
            attempt);
      }
    }
    if (registrationComplete && attempt >= FAST_ATTEMPTS) {
      log.warnf("Orphan cleanup abandoned after %s registration attempts", attempt);
      return;
    }
    scheduleDeferredRegistration(scheduler, attempt);
  }

  private void reportRegistrationFailure(boolean retry, Exception failure) {
    String schedules = "any @Recurring schedule";
    if (registrations != null && !registrations.isEmpty()) {
      List<String> missing =
          registrations.stream()
              .map(RecurringMethodRegistration::jobId)
              .filter(key -> !registeredKeys.contains(key))
              .toList();
      schedules = "the @Recurring schedules " + summarizeKeys(missing);
    }
    log.errorf(
        failure,
        "This node does not fire %s, because registration failed. %s",
        schedules,
        retry ? "Ratchet tries again every 60 seconds." : "Restart the node to try again.");
  }

  private static String summarizeKeys(List<String> keys) {
    int limit = 20;
    String listed = keys.stream().sorted().limit(limit).toList().toString();
    return keys.size() <= limit ? listed : listed + " and " + (keys.size() - limit) + " more";
  }

  private void reportUndeclaredSchedules(RecurringJobStore store) {
    if (store == null || undeclaredReported) return;
    try {
      List<String> undeclared = new ArrayList<>(store.findRecurringAnnotationKeys());
      undeclared.removeAll(declaredJobIds);
      if (!undeclared.isEmpty()) {
        log.infof(
            """
            The store holds @Recurring schedules %s that this node's code does not declare \
            or has disabled. This node does not fire them, but a node with another \
            application or version can. Before you remove one with \
            cancelRecurringJobByBusinessKey, check that no running node declares it.\
            """,
            summarizeKeys(undeclared));
      }
      undeclaredReported = true;
    } catch (RuntimeException e) {
      log.debug("Could not list stored @Recurring schedules", e);
    }
  }

  /**
   * Registers the discovered {@code @Recurring} methods that are not registered yet, and publishes
   * the ones that the store confirms. The recurring submit path reconciles existing masters by
   * business key, so registration is idempotent across retries and restarts while still applying
   * annotation changes.
   *
   * @return {@code true} once every valid method is registered and cleanup has completed or been
   *     skipped, so the caller can stop retrying; {@code false} if the store does not confirm a
   *     method although there was no error
   * @throws IllegalStateException if methods could not be registered, after all were tried; the
   *     first failure is the cause and the others are suppressed
   */
  public synchronized boolean registerRecurringJobs() {
    if (cleanupCutoff == null) {
      // Retries can go on for a long time. Cleanup still spares what was created since the start.
      cleanupCutoff =
          effective().instant().minusSeconds(options.recurring().convergenceWindowSeconds());
    }
    List<DeclaredRecurringMethod> snapshot = declarationSnapshot();
    RecurringJobStore store = resolveRecurringJobStore();
    reportUndeclaredSchedules(store);
    if (!registrationComplete) {
      if (registrations == null) {
        log.info("Starting registration of @Recurring annotated jobs");
        registrations =
            snapshot.stream().map(this::prepareRecurringMethod).flatMap(Optional::stream).toList();
      }
      registrationAttempts++;
      IllegalStateException registrationFailure = null;
      for (RecurringMethodRegistration registration : registrations) {
        String key = registration.jobId();
        if (registeredKeys.contains(key)) continue;
        try {
          registerJob(registration);
          if (store == null || store.findRecurringByBusinessKey(key).isPresent()) {
            registeredKeys.add(key);
          }
        } catch (Exception e) {
          log.logf(
              registrationAttempts <= FAST_ATTEMPTS ? Logger.Level.ERROR : Logger.Level.DEBUG,
              e,
              "@Recurring registration error: %s.%s",
              registration.beanClass().getName(),
              registration.methodName());
          if (registrationFailure == null) {
            registrationFailure =
                new IllegalStateException("Failed to register @Recurring jobs", e);
          } else {
            registrationFailure.addSuppressed(e);
          }
        }
      }
      if (registrationState != null) {
        registrationState.publish(Set.copyOf(registeredKeys));
      }
      if (registrationFailure != null) throw registrationFailure;
      if (registeredKeys.size() < registrations.size()) return false;

      registrationComplete = true;
      log.infof("Completed registration of %s recurring jobs", registeredKeys.size());
    }
    completeCleanup();
    return true;
  }

  private RecurringJobStore resolveRecurringJobStore() {
    if (beanManager == null) return explicitRecurringJobStore;
    if (recurringJobStoreInstance == null || !recurringJobStoreInstance.isResolvable()) {
      return null;
    }
    return recurringJobStoreInstance.get();
  }

  private void completeCleanup() {
    if (cleanupCompleted || !options.recurring().deleteUndeclaredOnStartup()) {
      return;
    }
    cleanupOrphanedRecurringJobs();
    // An exception leaves cleanup pending. Explicit lease contention is a completed skip.
    cleanupCompleted = true;
  }

  private void cleanupOrphanedRecurringJobs() {
    // Cleanup is destructive: it cancels stored schedules that this node's code does not declare.
    // The lease only stops two nodes cleaning up at the same moment; it is released after each run.
    // The convergence window spares schedules that a peer registered in the last N seconds. Neither
    // stops a node with an older version from canceling schedules that only newer nodes declare, so
    // cleanup is off by default.
    // A null coordinator is the explicit single-node/test path. Clustered deployments must wire a
    // StartupCoordinator so destructive orphan cleanup is lease-guarded.
    boolean leaseAcquired = startupCoordinator == null;
    if (startupCoordinator != null) {
      leaseAcquired =
          startupCoordinator.tryAcquire(ORPHAN_CLEANUP_ACTION, ORPHAN_CLEANUP_LEASE_TTL);
    }
    if (!leaseAcquired) {
      log.info("Another node holds the startup lease, skipping orphan cleanup");
      return;
    }
    try {
      int canceled =
          recurringAnnotationMaintenanceService.cancelOrphanedRecurringAnnotationJobs(
              declaredJobIds, cleanupCutoff);
      if (canceled > 0) {
        log.infof(
            "Canceled %s orphaned recurring jobs (annotations removed from codebase)", canceled);
      }
    } finally {
      if (startupCoordinator != null) {
        try {
          startupCoordinator.release(ORPHAN_CLEANUP_ACTION);
        } catch (Exception e) {
          log.debug("Failed to release orphan cleanup startup lease", e);
        }
      }
    }
  }

  private List<Bean<?>> recurringBeans() {
    if (discoveredRecurringBeanClasses.isEmpty()) {
      return new ArrayList<>(beanManager.getBeans(Object.class, Any.Literal.INSTANCE));
    }
    Set<Bean<?>> beans = new LinkedHashSet<>();
    for (Class<?> beanClass : discoveredRecurringBeanClasses) {
      beans.addAll(beanManager.getBeans(beanClass, Any.Literal.INSTANCE));
    }
    return new ArrayList<>(beans);
  }

  private synchronized List<DeclaredRecurringMethod> declarationSnapshot() {
    if (declarations != null) return declarations;

    Map<String, List<DeclaredRecurringMethod>> byId = new LinkedHashMap<>();
    Set<Class<?>> beanClasses =
        beanManager == null
            ? discoveredRecurringBeanClasses
            : recurringBeans().stream().map(Bean::getBeanClass).collect(Collectors.toSet());
    // A bean that replaces another one declares the schedules for both.
    Set<Class<?>> effectiveClasses =
        beanClasses.stream().map(this::resolveEffectiveClass).collect(Collectors.toSet());
    for (Class<?> beanClass : effectiveClasses) {
      for (var entry : RecurringMethods.find(beanClass).entrySet()) {
        Method method = entry.getKey();
        Recurring annotation = entry.getValue();
        if (!RecurringAnnotationParser.isEnabled(annotation)) {
          log.infof(
              "Skipping disabled recurring job: %s.%s", beanClass.getName(), method.getName());
          continue;
        }
        String jobId;
        try {
          jobId =
              RecurringAnnotationParser.generateJobId(
                  annotation, beanClass.getName(), method.getName());
        } catch (IllegalArgumentException e) {
          log.errorf(e, "Invalid @Recurring id for %s.%s", beanClass.getName(), method.getName());
          continue;
        }
        byId.computeIfAbsent(jobId, ignored -> new ArrayList<>())
            .add(new DeclaredRecurringMethod(beanClass, method, annotation, jobId));
      }
    }
    declarations = byId.values().stream().map(this::onlyDeclaration).toList();
    declaredJobIds = Set.copyOf(byId.keySet());
    return declarations;
  }

  private DeclaredRecurringMethod onlyDeclaration(List<DeclaredRecurringMethod> group) {
    DeclaredRecurringMethod first = group.get(0);
    if (group.size() == 1) return first;

    String methods =
        group.stream().map(DeclaredRecurringMethod::signature).collect(Collectors.joining(", "));
    throw new IllegalStateException(
        "Duplicate @Recurring id '"
            + first.jobId()
            + "' for "
            + methods
            + ". Give each method its own id.");
  }

  private Class<?> resolveEffectiveClass(Class<?> type) {
    try {
      Class<?> resolved = effectiveBeanClass.apply(type);
      // A producer bean reports the class that declares the producer, which says nothing here.
      return resolved != null && type.isAssignableFrom(resolved) ? resolved : type;
    } catch (RuntimeException e) {
      // An ambiguous or missing bean is never a replacement for another one.
      return type;
    }
  }

  private Optional<RecurringMethodRegistration> prepareRecurringMethod(
      DeclaredRecurringMethod declaration) {
    Class<?> beanClass = declaration.beanClass();
    String methodName = declaration.method().getName();
    Recurring annotation = declaration.annotation();
    String jobId = declaration.jobId();
    try {
      RecurringMethodValidator.validate(declaration.method());
      methodInvoker.validateBeanResolvable(beanClass);

      try {
        CRON_PARSER.parse(annotation.cron()).validate();
      } catch (IllegalArgumentException e) {
        log.errorf(
            """
            Invalid cron expression '%s' for @Recurring method %s.%s: %s. \
            Keeping any schedule already stored under id '%s'. This node does not fire it.\
            """,
            annotation.cron(), beanClass.getName(), methodName, e.getMessage(), jobId);
        return Optional.empty();
      }

      ZoneId zone;
      try {
        zone = ZoneId.of(annotation.zone());
      } catch (ZoneRulesException | IllegalArgumentException e) {
        log.errorf(
            """
            Invalid timezone '%s' for @Recurring method %s.%s: %s. \
            Keeping any schedule already stored under id '%s'. This node does not fire it.\
            """,
            annotation.zone(), beanClass.getName(), methodName, e.getMessage(), jobId);
        return Optional.empty();
      }

      JobPriority priority = RecurringAnnotationParser.mapPriority(annotation.priority());

      return Optional.of(
          new RecurringMethodRegistration(
              beanClass,
              methodName,
              declaration.method().getParameterCount() == 1,
              annotation,
              jobId,
              zone,
              priority));
    } catch (Exception e) {
      log.errorf(
          e,
          """
          Skipping @Recurring method %s.%s. \
          Keeping any schedule already stored under id '%s'. This node does not fire it.\
          """,
          beanClass.getName(),
          methodName,
          jobId);
      return Optional.empty();
    }
  }

  private void registerJob(RecurringMethodRegistration registration) {
    Class<?> beanClass = registration.beanClass();
    String methodName = registration.methodName();
    boolean hasJobContextParam = registration.hasJobContextParam();
    Recurring annotation = registration.annotation();
    String jobId = registration.jobId();
    String className = beanClass.getName();

    RecurringJobBuilder builder =
        invocationSubmissionService.scheduleRecurringInvocation(
            annotation.cron(),
            registration.zone(),
            new JobInvocation(
                RECURRING_INVOKE_METHOD.getDeclaringClass().getName(),
                RECURRING_INVOKE_METHOD.getName(),
                RECURRING_INVOKE_DESCRIPTOR,
                false,
                List.of(className, methodName, hasJobContextParam),
                null));

    JobOptions options =
        JobOptions.defaults()
            .withPriority(registration.priority())
            .withMaxRetries(annotation.maxRetries())
            .withBackoff(annotation.backoffPolicy(), Duration.ofMillis(annotation.backoffDelayMs()))
            .withTimeout(Duration.ofSeconds(annotation.timeoutSeconds()));

    builder.withOptions(options);
    builder.withBusinessKey(jobId);
    builder.withMisfirePolicy(RecurringAnnotationParser.misfirePolicy(annotation));
    builder.withOverlapPolicy(annotation.overlapPolicy());
    builder.withResource(annotation.resource());

    String signature =
        className + "#" + methodName + "(" + (hasJobContextParam ? "JobContext" : "") + ")";
    List<String> tags = new ArrayList<>(Arrays.asList(annotation.tags()));
    tags.add(RecurringJobStore.ANNOTATION_TAG);
    tags.add("sig:" + signature.hashCode());
    builder.withTags(tags);

    builder.submit();

    log.infof("Registered recurring job: %s with cron: %s", jobId, annotation.cron());
  }

  private Clock effective() {
    return clock != null ? clock : Clock.systemUTC();
  }

  /**
   * Resolves the set of bean classes that declare {@link Recurring} methods for this CDI container
   * by looking up the {@link RecurringMethodDiscoveryExtension} instance from the provided {@link
   * BeanManager}. Using the instance (rather than a static accessor) ensures deployment-scoped
   * isolation when multiple CDI containers share a JVM.
   */
  private static Set<Class<?>> resolveRecurringBeanClasses(BeanManager bm) {
    if (bm == null) {
      return Set.of();
    }
    try {
      RecurringMethodDiscoveryExtension ext =
          bm.getExtension(RecurringMethodDiscoveryExtension.class);
      return ext.getRecurringBeanClasses();
    } catch (Exception e) {
      return Set.of();
    }
  }

  private record DeclaredRecurringMethod(
      Class<?> beanClass, Method method, Recurring annotation, String jobId) {
    String signature() {
      String parameters =
          Arrays.stream(method.getParameterTypes())
              .map(Class::getTypeName)
              .collect(Collectors.joining(", "));
      return beanClass.getName() + "." + method.getName() + "(" + parameters + ")";
    }
  }

  private record RecurringMethodRegistration(
      Class<?> beanClass,
      String methodName,
      boolean hasJobContextParam,
      Recurring annotation,
      String jobId,
      ZoneId zone,
      JobPriority priority) {}
}
