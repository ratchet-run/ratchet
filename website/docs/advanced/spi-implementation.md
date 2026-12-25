---
sidebar_position: 6
title: SPI Implementation Guide
description: Complete guide to implementing Ratchet SPI interfaces for custom extensions
---

# SPI Implementation Guide

Ratchet is designed around a set of Service Provider Interfaces (SPIs) that decouple the core engine from specific implementations. Major extension points -- configuration, invocation resolution, result persistence, resilience, metrics, logging, storage, security, and cluster coordination -- are expressed as SPI interfaces that you can replace with your own implementation.

This guide covers the CDI wiring pattern, the complete SPI inventory, and Ratchet conformance tiers.
The compatibility tiers use `ratchet-tck-store` (store SPI), `ratchet-tck-api` (public API,
container-neutral), and `ratchet-tck-jakarta` (Jakarta EE conformance via Arquillian), with shared
JUnit support in `ratchet-tck-util`. See [Adopting the TCK](/conformance/adopting-the-tck) for the
public extension seams, Maven setup, report generation, and the integration work each tier requires.

## The CDI @Alternative Pattern

All SPI interfaces in Ratchet have default implementations provided by the reference implementation (RI). To replace a default with your own implementation, use CDI's `@Alternative` mechanism with `@Priority`:

```java
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.interceptor.Interceptor;

@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class MyCustomSpi implements SomeRatchetSpi {
    // Your implementation
}
```

### How It Works

1. The RI provides a default bean for each SPI (annotated `@ApplicationScoped` or produced via `@Produces` in `RatchetProducer`).
2. Your `@Alternative` bean is discovered by CDI during deployment.
3. The `@Priority(Interceptor.Priority.APPLICATION)` (value 2000) ensures your bean takes precedence over the RI default.
4. CDI injects your implementation everywhere the SPI type is used.

No XML, no configuration files, no service loader entries. Just annotate your class and put it on the classpath.

### Priority Ordering

If multiple alternatives exist for the same SPI, the one with the highest `@Priority` value wins:

| Priority Constant | Value | Typical Use |
|-------------------|-------|-------------|
| `Interceptor.Priority.LIBRARY_BEFORE` | 0 | Library defaults |
| `Interceptor.Priority.APPLICATION` | 2000 | Application overrides |
| `Interceptor.Priority.APPLICATION + 100` | 2100 | Override another alternative |

### Verifying Your Override

After deployment, verify your bean is active by injecting the SPI and checking the concrete type:

```java
@Inject
JobInvocationResolver resolver;

// In a startup observer or health check:
log.info("Active JobInvocationResolver: " + resolver.getClass().getName());
// Should print your class, not DefaultJobInvocationResolver
```

## Complete SPI Reference

Ratchet defines SPI interfaces across the API, RI, and store modules. Each entry below shows the interface, its default implementation, and a skeleton for a custom override.

### 1. JobInvocationResolver

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** Bytecode analysis of the callback

Resolves submitted callbacks into persisted job invocations.

```java
public interface JobInvocationResolver {
    JobInvocation resolve(Serializable callback);
    JobInvocation resolve(Serializable callback, List<Object> runtimeArguments);
}
```

**Override:**

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class AppInvocationResolver implements JobInvocationResolver {

    @Override
    public JobInvocation resolve(Serializable callback) {
        return resolve(callback, List.of());
    }

    @Override
    public JobInvocation resolve(Serializable callback, List<Object> runtimeArguments) {
        return new JobInvocation("com.example.JobTargets", "run", "()V", false, runtimeArguments);
    }
}
```

See [Payload and Result Customization](./custom-serialization.md) for detailed guidance.

---

### 2. RetryPolicy

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `DefaultRetryPolicy` (passthrough -- defers to job-level `maxRetries` and `backoffPolicy`)

Controls global retry behavior for failed jobs.

```java
public interface RetryPolicy {
    boolean shouldRetry(int attempt, Throwable cause);
    Duration getDelay(int attempt);
}
```

**Override:**

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class SmartRetryPolicy implements RetryPolicy {

    @Override
    public boolean shouldRetry(int attempt, Throwable cause) {
        return attempt <= 5 && isTransient(cause);
    }

    @Override
    public Duration getDelay(int attempt) {
        return Duration.ofSeconds(2L * (1L << Math.min(attempt - 1, 8)));
    }

    private boolean isTransient(Throwable t) {
        return t instanceof IOException
            || t instanceof TimeoutException;
    }
}
```

See [Custom Retry Policies](./custom-retry-policies.md) for detailed guidance.

---

### 3. ResilienceStrategy

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `DefaultResilienceStrategy` (built-in circuit breaker via `CircuitBreakerRegistry`)
**Annotation:** `@Incubating`

Wraps job execution with resilience patterns (circuit breakers, bulkheads).

```java
@Incubating
public interface ResilienceStrategy {
    <T> T execute(String serviceName, Callable<T> task) throws Exception;
    boolean isServiceAvailable(String serviceName);
    default Duration getRetryDelay(String serviceName) {
        return Duration.ofSeconds(30);
    }
}
```

**Override (Resilience4j):**

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class Resilience4jStrategy implements ResilienceStrategy {

    @Inject
    private io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry r4jRegistry;

    @Override
    public <T> T execute(String serviceName, Callable<T> task) throws Exception {
        return r4jRegistry.circuitBreaker(serviceName).executeCallable(task);
    }

    @Override
    public boolean isServiceAvailable(String serviceName) {
        var state = r4jRegistry.circuitBreaker(serviceName).getState();
        return state != io.github.resilience4j.circuitbreaker.CircuitBreaker.State.OPEN;
    }
}
```

See [Circuit Breakers](./circuit-breakers.md) for detailed guidance.

---

### 4. MetricsCollector

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `NoOpMetricsCollector` (empty methods)
**Adapter module:** `ratchet-micrometer` provides `MicrometerMetricsCollector`
**Annotation:** `@Incubating`

Receives callbacks covering job outcomes, success finalization, claims and submission gates, wakeups and executor routing, callback and signal events, store timing, poller and application circuit breakers, and encryption integrity/version signals. The complete callback and meter catalog is in [Metrics Collection](./metrics-collection.md#metricscollector-spi).

**Partial override:**

This abbreviated collector deliberately exports only the three basic job outcomes. Extend `NoOpMetricsCollector` when a partial view is intentional. A complete replacement should handle or delegate every callback listed in the catalog.

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class DatadogMetricsCollector extends NoOpMetricsCollector {

    @Inject
    private StatsDClient statsd;

    @Override
    public void jobStarted(UUID jobId, JobType type, JobPriority priority) {
        statsd.incrementCounter("ratchet.jobs.started",
            "type:" + type, "priority:" + priority);
    }

    @Override
    public void jobCompleted(UUID jobId, JobType type, long executionTimeMs) {
        statsd.incrementCounter("ratchet.jobs.completed", "type:" + type);
        statsd.recordExecutionTime("ratchet.jobs.duration", executionTimeMs,
            "type:" + type);
    }

    @Override
    public void jobFailed(UUID jobId, JobType type, Throwable cause, int attempt) {
        statsd.incrementCounter("ratchet.jobs.failed",
            "type:" + type, "family:" + ExceptionFamily.classify(cause).name());
    }
}
```

See [Metrics Collection](./metrics-collection.md) for detailed guidance.

---

### 5. JobLogger

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** Created by `DefaultJobLoggerFactory` as a per-execution `JBossLoggingJobLogger`, which bridges to JBoss Logging and optionally saves lines when `ratchet.logs.save-enabled=true`. Custom factories handle their own storage.
**Annotation:** `@Incubating`

Per-job isolated logging.

```java
@Incubating
public interface JobLogger {
    void info(String message);
    void debug(String message);
    void warn(String message);
    void error(String message);
    void trace(String message);
}
```

See [Custom Logging](./custom-logging.md) for detailed guidance.

---

### 6. ClassPolicy

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `PackagePrefixClassPolicy` (empty allowlist by default -- must be configured)
**Annotation:** `@Incubating`

Controls which classes can be loaded and executed as job targets. It gates which classes the engine will deserialize and run.

```java
@Incubating
public interface ClassPolicy {
    boolean isAllowed(String className);
}
```

**Override:**

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class AppClassPolicy implements ClassPolicy {

    private static final Set<String> ALLOWED_PREFIXES = Set.of(
        "com.mycompany.app.",
        "com.mycompany.shared."
    );

    @Override
    public boolean isAllowed(String className) {
        if (className == null || className.isEmpty()) {
            return false;
        }
        return ALLOWED_PREFIXES.stream()
            .anyMatch(className::startsWith);
    }
}
```

---

### 7. BeanResolver

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `CdiBeanResolver` (resolves beans via CDI `Instance<Object>`)
**Annotation:** `@Incubating`

Resolves bean instances by type, abstracting the DI mechanism.

```java
@Incubating
@FunctionalInterface
public interface BeanResolver {
    <T> T resolve(Class<T> type);
}
```

**Override (Spring context):**

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class SpringBeanResolver implements BeanResolver {

    private final ApplicationContext springContext;

    @Inject
    public SpringBeanResolver(ApplicationContext springContext) {
        this.springContext = springContext;
    }

    @Override
    public <T> T resolve(Class<T> type) {
        return springContext.getBean(type);
    }
}
```

---

### 8. ExecutorProvider

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `DefaultExecutorProvider` (Jakarta Concurrency managed executors via JNDI)
**Annotation:** `@Incubating`

Provides thread pools for job execution and scheduling.

A provider must also return a release executor: a pool it owns, separate from its scheduled executor, for release retries, hard-timeout writes and state flushes. The runtime refuses to start if both are the same instance. See [Release retries](../concepts/execution-model.md#release-retries).

```java
@Incubating
public interface ExecutorProvider {
    void initializeApplicationClassLoader(ClassLoader applicationClassLoader);
    ExecutorService getJobExecutor();

    default Optional<ExecutorService> getJobExecutor(String target) {
        return ExecutorTargets.PLATFORM.equals(target)
            ? Optional.of(getJobExecutor())
            : Optional.empty();
    }

    ScheduledExecutorService getScheduledExecutor();
    ScheduledExecutorService getReleaseExecutor();
}
```

The runtime calls `initializeApplicationClassLoader` before starting workers. All returned executors must use that loader for tasks, including executors obtained before initialization. Each accessor returns the same instance for the provider lifecycle. The default `getJobExecutor(String)` resolves only `ExecutorTargets.PLATFORM`; other targets return `Optional.empty()`.

The example requires Java 21. It uses virtual threads for the default job executor and scheduler. It does not register a separate `ExecutorTargets.VIRTUAL` target.

The example creates its own threads, which suits a runtime without Jakarta Concurrency. In a Jakarta EE server those threads are unmanaged, so job, scheduled and release work running on them cannot reliably use container services such as `java:comp` lookups or transactions. On a server, keep the default provider and point it at your own managed executors and thread factory with the `ratchet.worker.*-jndi` options. See [Configure store and concurrency resources](../deployment/installation.md#4-configure-store-and-concurrency-resources).

**Override (custom virtual thread pool):**

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class VirtualThreadExecutorProvider implements ExecutorProvider {

    private volatile ClassLoader applicationClassLoader =
        Thread.currentThread().getContextClassLoader();
    private final ThreadLocal<ClassLoader> previousLoader = new ThreadLocal<>();

    @Override
    public void initializeApplicationClassLoader(ClassLoader applicationClassLoader) {
        this.applicationClassLoader = applicationClassLoader;
    }

    private void beforeTask(Thread thread) {
        previousLoader.set(thread.getContextClassLoader());
        thread.setContextClassLoader(applicationClassLoader);
    }

    private void afterTask() {
        try {
            Thread.currentThread().setContextClassLoader(previousLoader.get());
        } finally {
            previousLoader.remove();
        }
    }

    private class ContextScheduler extends ScheduledThreadPoolExecutor {
        ContextScheduler(ThreadFactory factory) {
            super(2, factory);
            setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
            setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
        }

        @Override
        protected void beforeExecute(Thread thread, Runnable task) {
            super.beforeExecute(thread, task);
            beforeTask(thread);
        }

        @Override
        protected void afterExecute(Runnable task, Throwable failure) {
            try {
                super.afterExecute(task, failure);
            } finally {
                afterTask();
            }
        }
    }

    private final ExecutorService jobExecutor = Executors.newThreadPerTaskExecutor(task -> {
        // Each task gets a fresh virtual thread, so its loader needs no restoration.
        Thread thread = Thread.ofVirtual().unstarted(task);
        thread.setContextClassLoader(applicationClassLoader);
        return thread;
    });
    private final ScheduledExecutorService scheduler =
        new ContextScheduler(Thread.ofVirtual().factory());
    private final ScheduledExecutorService releases =
        new ContextScheduler(Executors.defaultThreadFactory());

    @Override
    public ExecutorService getJobExecutor() {
        return jobExecutor;
    }

    @Override
    public ScheduledExecutorService getScheduledExecutor() {
        return scheduler;
    }

    @Override
    public ScheduledExecutorService getReleaseExecutor() {
        return releases;
    }

    @PreDestroy
    void shutdown() {
        shutdown(releases);
        shutdown(jobExecutor);
        shutdown(scheduler);
    }

    private static void shutdown(ExecutorService executor) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
```

---

### 9. NodeIdentityProvider

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `DefaultNodeIdentityProvider` (generates a UUID, manages heartbeats)
**Annotation:** `@Incubating`

Provides the unique node identifier for multi-node deployments.

```java
@Incubating
public interface NodeIdentityProvider {
    String getNodeId();
}
```

**Override (hostname-based):**

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class HostnameNodeIdentityProvider implements NodeIdentityProvider {

    private final String nodeId;

    public HostnameNodeIdentityProvider() {
        try {
            String hostname = InetAddress.getLocalHost().getHostName();
            String pid = ProcessHandle.current().pid() + "";
            this.nodeId = hostname + "-" + pid;
        } catch (Exception e) {
            this.nodeId = UUID.randomUUID().toString();
        }
    }

    @Override
    public String getNodeId() {
        return nodeId;
    }
}
```

---

### 10. ClusterCoordinator

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `NoOpClusterCoordinator` (single-node no-op)
**Annotation:** `@Incubating`

Coordinates job scheduling across cluster nodes by broadcasting wakeup signals.

```java
@Incubating
public interface ClusterCoordinator extends AutoCloseable {
    void notifyNewWork(JobPriority priority, NodeIdentity source, String executionTarget);
    void registerWakeupListener(Consumer<JobWakeupHint> listener);
    void close();
}
```

**Override (Redis pub/sub):**

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class RedisClusterCoordinator implements ClusterCoordinator {

    private static final String CHANNEL = "ratchet:wakeup";

    @Inject
    private RedisClient redis;

    private final List<Consumer<JobWakeupHint>> listeners = new CopyOnWriteArrayList<>();

    @PostConstruct
    void subscribe() {
        redis.subscribe(CHANNEL, hint -> {
            for (Consumer<JobWakeupHint> listener : listeners) {
                listener.accept(hint);
            }
        });
    }

    @Override
    public void notifyNewWork(JobPriority priority, NodeIdentity source, String executionTarget) {
        redis.publish(CHANNEL, priority.name());
    }

    @Override
    public void registerWakeupListener(Consumer<JobWakeupHint> listener) {
        listeners.add(listener);
    }

    @Override
    public void close() {
        redis.close();
    }
}
```

### 11. StartupCoordinator

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `StoreBackedStartupCoordinator` (store-backed lease)
**Annotation:** `@Incubating`

Coordinates destructive startup work using a lease rather than an external leader-election system.

```java
@Incubating
public interface StartupCoordinator {
    boolean tryAcquire(String actionName, Duration leaseTtl);
    void release(String actionName);
}
```

---

### 12. JobLoggerFactory

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `DefaultJobLoggerFactory`
**Annotation:** `@Incubating`

Creates the job-scoped logger bound into `JobContext`.

```java
@Incubating
public interface JobLoggerFactory {
    JobLogger create(JobLoggerContext context);
}
```

---

### 13. ErrorSanitizer

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`
**Default:** `DefaultErrorSanitizer` (strips JDBC URLs, credentials, emails, truncates to 2000 chars)
**Annotation:** `@Incubating`

Sanitizes exception messages before they are persisted to the job store or published in events.

```java
@Incubating
public interface ErrorSanitizer {
    String sanitize(Throwable ex);
}
```

**Override (custom PII patterns):**

```java
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class StrictErrorSanitizer implements ErrorSanitizer {

    private static final Pattern SSN =
        Pattern.compile("\\b\\d{3}-\\d{2}-\\d{4}\\b");
    private static final Pattern CREDIT_CARD =
        Pattern.compile("\\b\\d{4}[- ]?\\d{4}[- ]?\\d{4}[- ]?\\d{4}\\b");
    private static final int MAX_LENGTH = 300;

    @Override
    public String sanitize(Throwable ex) {
        if (ex == null) return "null";

        String className = ex.getClass().getName();
        String message = ex.getMessage();
        if (message == null) return className;

        String sanitized = message;
        sanitized = SSN.matcher(sanitized).replaceAll("***SSN***");
        sanitized = CREDIT_CARD.matcher(sanitized).replaceAll("***CC***");

        String result = className + ": " + sanitized;
        if (result.length() > MAX_LENGTH) {
            result = result.substring(0, MAX_LENGTH - 3) + "...";
        }
        return result;
    }
}
```

The default implementation already handles JDBC URLs with embedded credentials, URLs with userinfo, email patterns, and common credential key-value patterns (`password=...`, `token=...`, etc.).

---

### 14. LambdaDescriptor

**Module:** `ratchet-api`
**Package:** `run.ratchet.spi`

This is a record (not a replaceable SPI) that describes the result of lambda analysis. It is included here for completeness:

```java
@Incubating
public record LambdaDescriptor(
    String targetClass,      // Fully qualified class name
    String methodName,       // Method name
    String methodDescriptor, // JVM method descriptor
    boolean isStatic,        // Whether the method is static
    Object[] capturedArgs,   // Captured arguments; runtime slots hold null
    List<Integer> runtimeArgIndexes // Functional-interface indexes aligned with capturedArgs
) { }
```

`runtimeArgIndexes` identifies runtime slots by functional-interface parameter index; null entries mark captured or constant slots, and a null or all-null list is normalized to null. The list is defensively copied and unmodifiable.

## Store SPI: Custom Persistence

The store layer is the largest SPI surface in Ratchet. The mandatory `JobStore` interface composes only the persistence concerns every conforming store must provide. Capabilities a store may legitimately lack are advertised separately and discovered through a runtime probe, so a minimal backend implements the core and nothing more:

```java
public interface JobStore
    extends JobCrudStore,        // Basic CRUD for job entities
            JobClaimStore,       // Atomic job claiming for execution
            JobTerminalStore,    // Terminal success/failure/cancel transitions
            JobRetryStore,       // Retry scheduling
            JobPauseStore,       // Pause/resume transitions
            JobBatchStatusStore, // Non-terminal status and batch/orphan operations
            JobBulkStore,        // Bulk operations (orphan recovery, cleanup)
            NodeStore,           // Node registration, heartbeat, crash recovery
            TagStore             // Job tag writes
{
    // Probe for an optional capability this store may also implement. The default reflects Java
    // type membership: a store advertises a capability simply by implementing its interface.
    default <T> Optional<T> capability(Class<T> type) {
        return type.isInstance(this) ? Optional.of(type.cast(this)) : Optional.empty();
    }
}
```

A store opts into an optional capability by additionally implementing its interface. Callers never assume a capability is present; they probe for it, and the engine disables the dependent feature when it is absent:

```java
jobStore.capability(SignalStore.class)
    .ifPresent(signals -> signals.deliverSignalByKey(key, payload));
```

Ratchet ships MySQL, PostgreSQL, Oracle, SQL Server, and MongoDB implementations. The SQL stores advertise every capability; MongoDB does not advertise `TransactionalCompletionStore`. To implement a custom store (for example DynamoDB, Redis, or an in-memory test backend), implement the core `JobStore`, plus any optional capabilities your backend can support, and validate it against the TCK.

### Core Store Interfaces (mandatory)

| Interface | Responsibility | Key Methods |
|-----------|---------------|-------------|
| `JobCrudStore` | Create, read, update, delete jobs | `save()`, `findById()`, `findMetadataById()`, `delete()` |
| `JobClaimStore` | Atomic job claiming for execution, and the current claim of a job | `claimNextBatch()`, `claimNextBatchOptimized()`, `currentClaim()` |
| `JobTerminalStore` | Terminal success, failure, and cancellation transitions | `markJobSucceeded()`, `markJobFailedTerminal()`, `cancelJob()` |
| `JobRetryStore` | Retry scheduling and attempt-state updates | `retryClaim()`, `scheduleJobRetry()`, `releaseClaim()`, `releaseClaimForMissingTarget()`, `markMissingTarget()`, `clearMissingTarget()`, `incrementRetryAttempt()` |
| `JobPauseStore` | Pause and resume transitions | `transitionToPaused()`, `transitionFromPausedAtomic()` |
| `JobBatchStatusStore` | Non-terminal status, pickup, and orphan operations | `updateJobStatus()`, `compareAndSwapStatus()`, `resetRunningJobs()` |
| `JobBulkStore` | Bulk operations | `bulkInsert()`, `resetOrphanJobs()`, `closeStaleExecutions()`, `deleteDlqOlderThan()` |
| `NodeStore` | Node registration, heartbeat, and crash recovery | `upsertHeartbeat()`, `findInactiveNodesSince()`, `findAllNodes()` |
| `TagStore` | Job tag writes | `insertTags()`, `deleteTagsByJobId()` |

### Optional Capabilities

A store advertises each of these by implementing the interface; the engine probes with `capability()` and disables the feature when the capability is absent. Explicitly enabling durable events instead fails startup without `EventOutboxStore` and `LockStore`.

| Capability | Responsibility | Key Methods |
|-----------|---------------|-------------|
| `RecurringJobStore` | Recurring-master persistence | `claimRecurringExecutions()`, `commitRecurringExecutions()`, `cancelRecurringAndArchive()` |
| `BatchStore` | Batch progress tracking and metrics | `createBatch()`, `saveBatch()`, `incrementCompletedAtomic()`, `markBatchCompleteIfReady()` |
| `WorkflowConditionStore` | Workflow branch conditions | `saveCondition()`, `findConditionsByParentJobId()` |
| `SignalStore` | Signal-waiting jobs | `deliverSignalById()`, `deliverSignalByKey()`, `findTimedOutSignalJobs()` |
| `ResourcePermitStore` | Resource permits and their waiting line | `tryAcquirePermit()`, `releasePermit()`, `wakeWaiters()` |
| `EventOutboxStore` | Durable terminal delivery | `findEventsCreatedBefore()`, `deleteEvents()` (at most 500 IDs); insert `JobCompletionPlan.outboxEvents()` atomically only when completion wins |
| `TransactionalCompletionStore` | Transactional completion, checkpoints and claim recovery | `settleClaim()`, `terminalOutcome()`, `requireJoinedTransaction()`, `writeClaimState()`, and current planning reads (SQL stores only) |
| `LockStore` | Distributed locks | `tryLock()`, `unlock()`, `renewLock()`, `releaseLeaseFromInactiveNode()` |
| `ArchiveStore` | Job archiving | `archiveAndDeleteJobsBatch()`, `findArchivedJobs()` |
| `JobQueryStore` | Read-only admin/query projections and tag lookups | `searchJobs()`, `countJobs()`, `findJobIdsByTag()` |
| `JobAnalyticsStore` | Aggregate counts, rates, and percentiles | `countJobsByStatus()`, `getQueueWaitTimePercentile()` |
| `JobAuditStore` | Execution history and per-job logs | `saveExecution()`, `findExecutionsByJobId()`, `appendLogs()`, `findLogsByJobId()` |
| `JobPropertyStore` | Indexed plaintext extension metadata | `putProperty()`, `getProperty()`, `getPropertiesByPrefix()` |
| `JobStateStore` | Mutable per-job, per-namespace JSON state with version CAS | `getState()`, `initState()`, `updateState()`, `VersionedState` |

### Archiving finished jobs

`ArchiveStore` moves finished jobs in two steps. `findJobIdsForArchiving` selects ids, then `archiveAndDeleteJobsBatch` moves them in one transaction.

- Neither step may decode the payload, the callbacks or the params. They can hold a value that this node cannot decrypt, and the archive does not keep them. Build the payload summary from the target class and method name.
- A newer version can add a backoff policy during a rolling upgrade. Use `ArchiveHelper.archivedBackoffPolicy` to archive the job with `NONE` if this version does not know the policy name.
- Throw `RatchetTransientStoreException` only for an error that a later try can get past. The engine stops the pass on it. After any other error it moves the jobs of the batch one at a time and leaves the rejected ones in place.
- `jobArchiveBatchSize` has no upper limit. If the database limits the parameters in a statement, split the statement and keep the parts in the one transaction.

`AbstractArchiveStoreContract` checks these rules. Its unknown backoff policy case skips unless your subclass overrides `overwriteBackoffPolicy` to write a raw policy name on a job. If your schema accepts only the known names, also override `allowAnyBackoffPolicyName` to lift and restore that rule.

### Queue wait percentile

`JobAnalyticsStore.getQueueWaitTimePercentile(percentile, since)` covers the jobs that succeeded at or after `since`. Ratchet calls it with a window of one hour each time it reads the queue health, so make sure that an index on the status and the finish time supports it.

- Return a wait that a job recorded. Do not interpolate between two values.
- Leave out jobs without a recorded wait. Do not count them as zero.
- Return 0 when no job in the window has a recorded wait.

### Saves and the job version

`JobCrudStore.save()` is an optimistic write. The version it must check is the job version, the value `JobEntity.getVersion()` returns. If the entity's job version differs from the stored one, `save()` throws `RatchetOptimisticLockException` and writes nothing, even when every field it would write matches the stored job.

A live write that changes a field `save()` writes back must advance the job version in the same statement. Charging and releasing a claim through `retryClaim` adds two, preserving the version after both changes. Finishing a retry already charged by an earlier worker adds one. Each operation below adds one.

- claims, `tryPickUpJob`, and the orphan, startup and shutdown resets
- `updateJobStatus` and `compareAndSwapStatus` to a live status, and the pause and resume transitions
- `incrementRetryAttempt`, `scheduleJobRetry`, `releaseClaim` and `releaseClaimForMissingTarget`, including a retried or released batch child that goes back to `PAUSED`
- permit parking in `tryAcquirePermit`, and `wakeWaiters`
- signal delivery, and batch pause and resume
- a `save()` that changes a scheduling or status field and leaves the job live

A store whose `save()` replaces the whole job, as MongoDB does, must also add one for tag inserts and deletes, and for any other write to a field the entity carries. A write that changes nothing `save()` writes back, such as `writeClaimState`, `markMissingTarget`, `clearMissingTarget` or a job state row, leaves the version alone.

A write that ends a live job or makes a terminal job live again, such as a terminal transition or `resetFailedToPending`, must also make older entities stale. It can do this through the job version, through the stored terminal status, or through a second version that every save also increments. A store with a second version checks both.

The SQL stores keep two versions. The queue row's `version` column in `scheduler_job_queue` is the job version. A terminal job has no queue row, so its job version reads as 0. The `row_version` column in `scheduler_job` is the second version, and `JobEntity.getRowVersion()` returns it. MongoDB keeps one `version` field on the job document.

| | MySQL, PostgreSQL, Oracle and SQL Server | MongoDB |
|---|---|---|
| What `save()` compares | First `getRowVersion()` with `row_version`, on every save. Then, for a live job, `getVersion()` with the queue row's `version`. | `getVersion()` with `version` |
| What a successful `save()` increments | `row_version`, on every save. Also the queue row's `version` when the save changes a scheduling or status field and the job stays live. | `version` |
| Claims, pick-up, the orphan, startup and shutdown resets, status updates and swaps, pause and resume, retry attempts and retries, parks, wake-ups, signal delivery, batch pause and resume | the queue row's `version` | `version` |
| Terminal transitions | `row_version`, and the queue row is deleted | `version` |
| `resetFailedToPending` | `row_version`, and the queue row is written again at version 0 | `version` |
| Tag inserts and deletes | neither, because tags are in their own table | `version` |
| `writeClaimState` and job state writes | neither | neither |

Bulk writes stay as one statement. Add `version = version + 1` to the `SET` list, or `$inc` the field in MongoDB, and do not read the rows first.

Without the increment, a caller holding an entity read before the write could save it and put back the old status, owner, attempt count or schedule. For example, it could undo a pause or a delivered signal. To change a job after any of these writes, read it again and save the new entity.

The TCK checks each write on its own. It reads a job, runs the write, saves the stale entity, and expects `RatchetOptimisticLockException` with the write's effect still in place. For a save that moves only the scheduled time, it also checks that the stored job version changed.

### Business-key reservation contract

For a job that has a business key and is not created in a terminal state, `JobCrudStore.create()` must reserve the key before writing the idempotency key or job rows. A job created in a terminal state does not reserve its key, so it can be created while another job holds that key. A held key must raise `BusinessKeyReservationConflictException` without writing anything for the losing job. The caller's transaction must remain usable. Never raise this exception after writing job data.

`JobBulkStore.bulkInsert()` follows the same rule: it reserves a job's key only when the job is not created in a terminal state. If a write in your store waits for a key that another transaction has written but not committed, `bulkInsert()` must also write keys in the same order as `create()`: business-key reservations first, then idempotency keys, then job rows. Otherwise a bulk insert and a create that share both keys can deadlock.

`AbstractBusinessKeyReservationContract` checks this contract, including recurring holders, concurrent winners, holders committed after the caller's first read and the key order of bulk inserts.

### Business-key holds after a running cancel

`JobTerminalStore.cancelRunningJob(id, keyHeldUntil)` with a non-null `keyHeldUntil` keeps the job's reservation as a hold, so the key stays taken while the cancelled body still runs. Only `releaseBusinessKeyHold`, `releaseBusinessKeyHolds` and `deleteExpiredBusinessKeyHolds` may remove a hold. Every other write must leave it in place:

- `JobCrudStore.delete` of a held job throws `IllegalStateException` and writes nothing.
- `JobBulkStore.deleteJobsByIds` skips held jobs and returns the number of jobs it deleted.
- `ArchiveStore.findJobIdsForArchiving` and `countJobsForArchiving` leave held jobs out. `archiveAndDeleteJobsBatch` throws `RatchetTransientStoreException` and changes nothing when a member is held.
- `JobBatchStatusStore.cancelJobsByTag` deletes the reservations of only the jobs that the call cancels.

Make each check in the delete's own transaction, after locking the job's queue row and then its job row. That is the order `cancelRunningJob` locks them in, so a cancel and a delete of the same job cannot both win. `AbstractActiveBusinessKeyContract` checks these rules.

The orphan scan calls `releaseBusinessKeyHolds` and `deleteExpiredBusinessKeyHolds`, so neither should wait for a hold row that another transaction has locked. Skip that row, leave it for a later call, and return only the number of holds the call deleted. The bundled SQL stores lock the candidate rows through the primary key with a skip-locked read (`FOR UPDATE SKIP LOCKED`, or `UPDLOCK, READPAST` on SQL Server) and delete only the rows they locked. A skipped hold should not use up the expiry sweep's `limit`. The bundled SQL stores read the expired holds a page at a time, in expiry order, and read the next page while fewer than `limit` holds are deleted, up to ten pages per call.

`NodeStore.deleteInactiveNodesByIds` must keep the row of a node that still has a hold from one of its claims, so the next orphan scan finds the node again and calls `releaseBusinessKeyHolds` for it once more. Read the remaining holds with a read that neither skips nor waits for a locked hold row, then delete only the other nodes. A transactional store does both in one transaction. `AbstractActiveBusinessKeyContract` checks this rule.

### Attempt-fenced terminal completion

`JobTerminalStore.commitCompletion(JobCompletionPlan)` atomically checks the primary status
and each supplied guard before applying any terminal, dependency, batch, reservation, or outbox
effects. For a claimed worker, compare `expectedClaimSeq` and, when supplied, `expectedAttempts`.
For a signal-timeout completion, require WAITING status and compare both `expectedWaitingVersion`
and `expectedAttempts`. A mismatch returns `JobCompletionResult.notCommitted()` with no writes.

SQL stores compare the locked queue row's attempts after checking its claim sequence. MongoDB
includes the expected attempts in the same update filter as status and claim sequence. Workers
pass their original claim-time count for terminal writes, including forced failure after an
uncertain retry. The planned terminal count can include the charge for the failed body. A
changed stored count rejects that completion. Hard-timeout completions and unclaimed
completions outside the signal-timeout path pass null. A signal-timeout completion passes the previous attempt count
and the queue version observed by the scanner.

### Claim-fenced job state

The `JobStateStore` overloads that accept `expectedClaimSeq` return `StateWriteResult`.
The claim fence must be atomic with the state write. Check both RUNNING status and
`claim_seq`. Orphan recovery can change status to PENDING without changing the sequence.
Return `SUPERSEDED` for a missing or non-live claim, including a missing job. Return
`VERSION_CONFLICT` for an existing init row or a failed version comparison on a live claim.
Preserve validation and encryption behavior, and increment only the state version on updates.

### Attempt-fenced retry charge

Each `ExpiredSignalWait` carries the live queue version. The scanner reloads the job and checks
that it is still WAITING with the same version and deadline. It takes the attempt count from the
reloaded job. Implement
`JobRetryStore.retryWaitingAfterSignalTimeout(id, error, scheduledTime, expectedAttempts, expectedVersion)`
as one conditional update: match WAITING, the queue version and the previous attempt count,
charge one retry and reschedule using the same paused-parent routing as other retries. If signal
delivery, pickup or a newer wait wins, leave the job, attempts and worker ownership untouched.
For an exhausted wait, `commitCompletion` must match `JobCompletionPlan.expectedWaitingVersion()`
and `expectedAttempts()` together with WAITING status before applying terminal effects.

`JobRetryStore.retryClaim(ClaimRetry)` performs an ordinary worker or watchdog retry in one
backing-store transaction. Read the batch association from the stored child and lock or fence
the parent before updating the child. Require RUNNING status, the exact claim sequence and
the expected attempt count. Release to PENDING, or to PAUSED with paused-from PENDING if
the parent is paused. Store the deadline, error and charged count, and clear the pickup fields.
Return `SCHEDULED` after both changes succeed. A watchdog finishing an already charged
claim from an older worker retains the stored count. If `ClaimRetry.failedExecution()` is
present and the store supports `JobAuditStore`, save the failed execution using its existing
ID in the same transaction that schedules the retry. If `existingClaimOnly()` is true, update
only the matching existing RUNNING audit row. A successful retry can leave history unchanged
when that row was never created. A missed retry leaves the execution history unchanged.

An optional `ClaimExecutionAuditStore` records the execution ID under the live claim fence
when beginning an audit. This lets the watchdog finish a timeout before the worker receives
the audit start reply. `finishFailedExecution(execution, claimSeq)` matches the exact
execution ID, job ID, and claim sequence. Update only a RUNNING row without an accepted
cancellation. A missing, mismatched, or finished row returns `false` without a write.

Classify a miss in the same transaction. Return `CANCELED_UNDER_CLAIM` when the durable
cancellation marker matches the claim, and `SUPERSEDED` for other lost ownership.
Return `PARENT_CLOSED` only for a still-owned child whose parent is missing or has a status
other than PENDING or PAUSED. Include the parent ID from the stored child and the parent's
status when it exists. A missed request leaves both rows unchanged.

When a retry finds a closed parent, call `JobCompletionPlan.withBatchAssociationGuard()`
and pass the returned plan to terminal completion. If `plan.guardBatchAssociation()` is
true, check that the stored child's batch parent still matches `plan.batchId()` after
matching the primary row's ownership fences. A null batch ID
requires that the child have no batch parent. If the association changed, throw
`JobCompletionPlan.BatchAssociationChanged` with the current parent ID before applying any
terminal, dependency, batch, or outbox changes. The caller can then rebuild the plan.

`incrementRetryAttempt(id, expectedClaimSeq, expectedAttempts)` remains a standalone
operation. It requires RUNNING or WAITING status, matches each supplied fence and returns
the new count, or -1 on a miss. A successful increment adds one to the job version.

### No-charge claim release

`JobRetryStore.releaseClaim(id, reason, scheduledTime, expectedAttempts, claimSeq)` returns a
claim a worker gives back before running its payload or when a finished run asks to continue
later. Atomically require RUNNING status, matching `claim_seq`, and
`attempts == expectedAttempts`. WAITING jobs are rejected. Preserve the stored count. A changed
count makes the release return false, including when an earlier worker has already charged the
claim. Set the reason as `last_error` (null clears it) and the scheduled time,
clear `picked_by`/`picked_at`, and add one to the job version. For batch children, serialize the parent-status check and child update with pause/resume,
releasing into PAUSED with paused-from PENDING when the parent is PAUSED. The entire operation
uses one REQUIRED transaction. The background drainer's revoked check only avoids a write;
the attempt-count and claim-sequence fences enforce ownership.

### Read a job without its payload

`JobCrudStore.findMetadataById(id)` returns a live or finished job without decoding its payload. Ratchet
calls it to cancel, pause, resume, retry or signal a job by its ID, and to end a job that `findById` cannot
read. It must therefore work when any of the fields that it leaves out is damaged.

- Fill every field that `findById` fills, except payload, params, both callback payloads, job result, signal
  payload, trace context, tags and backoff policy. Do not read or decode those.
- Read the status, the job version, the row version and the claim sequence in one read. Use the same
  transaction attribute, isolation and error translation as `findById`, and take no lock.
- Return the fields as a `JobMetadata` that is not a `JobEntity`. `JobMetadata.copyOf(entity)` makes such a
  copy. Ratchet cannot pass it to `save()`, which would delete the stored payload.
- If your database does not check the type of a field, treat a field of the wrong type as missing. Fail for a
  wrong status, job type, caller principal, job version or scheduled time, because the authorization policy
  needs the caller and status writes compare the version and the time. Treat an unclear `encryptedPayload`
  as true, so that a delivered signal is not stored in plain text.

`findMetadataByIds(ids)` and `findDependantMetadata(parentId, limit, offset)` return the same fields for a
list of jobs. They return the same rows, in the same order, as `findByIds` and `findDependants`. Ratchet uses
them to cancel and end chains, branches and batch callbacks, and to recover batches. One job with damaged
data must not fail the whole list.

`findStoredJob(id)` reads the whole job with its tags, like `findById`. If the stored data cannot be decoded,
it returns `StoredJob.Undecodable` with the metadata, the tags and the failure, instead of throwing. Use
`StoredDataFailure.classify(failure)`: return `Undecodable` for `UNREADABLE` and `NEWER_ENVELOPE`, and throw
every other failure, such as an outage of the database or the key service. Catch the failure inside the
store method, because a store method that throws can mark the caller's transaction for rollback. Ratchet
uses this read when a job succeeds, to pass its result to a follow-up, and for `getJobDetail`. When any read
meets a trace context entry whose value is null, drop the entry instead of failing the read. The entry
carries nothing, and the TCK checks that the read drops it.

A read stops at the first field that fails, so that field could hide a worse failure in a later one.
`StoredDataFailure.needsOtherFields` is true for every first failure about stored data except a removed key
or damaged ciphertext, for example a key service outage, a value that a newer Ratchet version wrote or an
unknown backoff policy. Then check the payload, both callbacks and every parameter value before you decide:
decrypt each one on its own and keep the worst failure with `StoredDataFailure.worse`, which uses the same
ranking as `classify`. A removed key or damaged ciphertext makes the job unreadable. Otherwise a key service
outage makes the read throw, and a newer envelope makes the success write wait for an upgraded node. This
costs at most one more decrypt per protected value, and only on this path. During a key service outage
those decrypts ask the key service again. A read that decodes, or that fails first on a removed key or
damaged ciphertext, makes no extra key calls.

Rank the same way in `findById` and every other read that returns a full `JobEntity`, and throw the worst
failure. Ratchet decides from that failure what to do with a job it cannot load: a removed key or damaged
ciphertext sends it to the dead letter queue at once, a key service outage or a newer envelope gives the
claim back, and a signal wait whose job has a removed key times out. The TCK checks that the value read
first does not change the failure that `findById` throws.

`JobQueryStore.searchStoredJobs(filter, limit, offset)` is the same rule for searches. It returns the rows
that `searchJobs` returns, with the same filters, order, paging, limits and tags, including archived rows.
A row whose stored data cannot be decoded becomes `StoredJob.Undecodable`, with the metadata that
`findMetadataById` would return. Decide each row on its own, inside the store method, with the same
classification. `searchJobs` stays strict. Ratchet uses `searchStoredJobs` for `findJobs`, `getDependants`
and `getBatchChildren`, and marks such rows with `JobSummary.dataUnreadable`.

`RecurringJobStore.searchStoredRecurring(filter, limit, offset)` does the same for recurring schedules. It
returns the page of `searchRecurring`, and a schedule whose payload or callbacks cannot be decoded becomes
`StoredRecurringJob.Undecodable` with a `RecurringJobMetadata` read from the plain columns.
`StoredRecurringJob.read` applies the rule for you. Pass it a function that checks the payload and both
callbacks as described above. A schedule has no parameter values. `RecurringJobRows.rankSurfaces` does this
for the column order of the SQL stores. Recurring schedules follow a more tolerant rule than jobs: any
failure that is not an outage makes the schedule unreadable, even one that `classify` returns as `OTHER`,
such as a `KeyProvider` that throws an `IllegalStateException`. Such a first failure is ranked like the
others. Only an outage fails the read, and only when no value of the schedule has a removed key or damaged
ciphertext. `StoredRecurringJob.unreadableCause` holds this rule. `claimRecurringExecutions` must give every
schedule the same verdict, so pass the same function to `RecurringScan.examine`, which uses the same rule.
Pass both the same decode function too.
If the claim reads another stored value before it fires a schedule, such as tags that it copies to the
fired jobs, decode that value in this function, so that the list marks the schedule as the claim sets it
aside. A schedule without a payload is unreadable as well: `StoredRecurringJob.Decoded` refuses it with an
`IllegalArgumentException`, and `read` and `RecurringScan.examine` both build one.
`AbstractUnreadableRecurringScheduleContract` checks both.

`TransactionalCompletionStore` has the planning twins `findStoredJobForCompletion`,
`findMetadataByIdsForCompletion` and `findDependantMetadataForCompletion`. They return what the plain reads
return, require the caller's transaction and read current rows. The MySQL store takes shared locks until
the transaction ends.

`AbstractJobCrudStoreContract` and `AbstractTransactionalCompletionStoreContract` check the returned fields,
jobs whose encryption key is gone among readable ones, order and paging, and that `findById`, `findByIds`,
`findDependants` and `claimNextBatch` still fail for such a job. `AbstractJobQueryStoreContract` checks
`searchStoredJobs` the same way, and checks that a key service outage still fails the search. `findMetadataById` replaces
`JobBulkStore.findOrphanCompletionSnapshot`, which returned fewer fields and only worked for running jobs.

### Release a claim whose code is missing

`JobRetryStore.releaseClaimForMissingTarget(id, reason, scheduledTime, expectedAttempts, claimSeq, missingSince)`
follows every rule of `releaseClaim`. In the same write, it stores `missingSince` on the job if the job
has no such time yet. A time that is already there stays. The engine passes a value that it read from
`getDatabaseTime()`, so store it as given.

`JobRetryStore.markMissingTarget(id, missingSince)` stores the time on a job that has no claim, such as a batch
parent whose workflow condition names a class that the node does not have. Use one conditional write. Keep a
time that is already there, and change nothing else, including the job version and the update time. Return true when
the job is live, also if it already had a time. Return false and write nothing when the job does not
exist or has ended.

`JobRetryStore.clearMissingTarget(id, claimSeq)` removes the stored time. Require RUNNING status and a
matching `claim_seq`, and return false on a miss. Change nothing else, including the job version and
the update time, because the engine calls it just before the job's body runs.

The engine also uses `releaseClaimForMissingTarget` for a job whose stored data it cannot read. Do not decode
the payload in either method. `findMetadataById` must return the stored time.

The stored time belongs to the store. Return it as `JobEntity.getTargetMissingSince()`, and keep it when
`save()` writes an entity with another value. Claims, retries, other releases and the orphan, startup
and shutdown resets keep it too. Both `resetFailedToPending` methods clear it.

### Cancel a branch with an error

A `DependencyTransition` in a `JobCompletionPlan` can carry an error message when it cancels a job. Save it in the
same transaction and return it as `JobEntity.getLastError()`. Ratchet uses it for a workflow branch that it could
not decide.

### Claim state in the caller's transaction

`TransactionalCompletionStore.writeClaimState` saves the checkpoint of a
`JobContext.runInTransaction` unit, as the last step of the unit's transaction:

- Require the caller's transaction (`MANDATORY`) and never start one. Never retry.
- Validate the namespace, the state size and the version before any SQL.
- Flush pending entity changes. Then lock the job's queue row with the same exclusive lock as
  completion (`FOR UPDATE`, or `UPDLOCK, ROWLOCK` on SQL Server) and keep it until the caller's
  transaction ends. Return `SUPERSEDED` unless the row is RUNNING under the expected claim
  sequence. A missing row also returns `SUPERSEDED`.
- Read every row current. An earlier read in the same transaction may have taken a snapshot,
  as MySQL does at REPEATABLE READ; the write must not use it.
- With a null expected version, insert at version 0 only when no row exists. Otherwise update
  only when the stored version matches, and add one to it. Return `VERSION_CONFLICT` when the
  row does not match, and write nothing.
- The caller rolls back its transaction after `VERSION_CONFLICT` and runs nothing more in it.
  So the conflict may leave the transaction rollback-only, as a failed insert does on MySQL.
- Encrypt the state under the same rules as `JobStateStore`.

`AbstractTransactionalCompletionStoreContract` checks these rules, including the lock hold, a
concurrent cancel, and a stale snapshot. Its fixture hooks run owner transactions, find lock
waits, count statements and raise the isolation level.

### Recovering a claim after a lost commit reply

With `TransactionalCompletionStore`, the engine starts a transaction for each batch.
`claimNextBatchOptimized` must join that transaction so the engine can record claims before commit.
The engine calls `requireJoinedTransaction()` first. If that fails, it logs one warning and claims
without this recovery.

For a claim that was never dispatched, `settleClaim()` runs in a new transaction
(`REQUIRES_NEW`). Lock the queue row without waiting and use the latest committed state.

- Return `BUSY` if the row is locked. The claim may still be committing. Try again later.
- For a `RUNNING` job with the same node and sequence, reset it to `PENDING`, keep the
  sequence, increment the version and count no crash. Return `RELEASED`.
- Otherwise return `NOT_HELD` without changing anything, including when the job is missing.

### Claim-owned resource permits

`tryAcquirePermit` and `releasePermit` take the attempt's `claimSeq`, and a permit belongs to
that claim:

- Check that the resource is configured first, and throw `IllegalArgumentException` when it is not.
- Return `SUPERSEDED`, and write nothing, unless the job is RUNNING with that `claim_seq` and
  picked by the `nodeId` passed in. The permit records that node, and the permit clean-ups rely on
  it matching the job's `picked_by`. This is
  a point-in-time check. Unlike the job-state fence above, it need not be atomic with the write:
  a claim change that commits after it does not fence the permit write, so the earlier claim can
  still get `ACQUIRED`. That claim then holds the permit until it releases it. If that leaves the
  resource at capacity, the newer claim waits. If a slot is still free, the newer claim gets its
  own permit, and both attempts hold one at the same time.
- A repeat call by the same claim returns `ACQUIRED` and uses no more capacity.
- Otherwise insert a permit for the claim when the resource has capacity (`ACQUIRED`), or park
  the job and return `AT_CAPACITY` (see [Resource waiters](#resource-waiters)). Count every permit of the resource, including one that an older claim of the
  same job still holds. A retry never reuses its earlier attempt's permit. When the resource is
  full, the retry waits until that permit is released or cleaned up. When a slot is free, the
  retry takes it, and the job holds two permits until the older one goes.
- `releasePermit` removes only the permit that belongs to the given claim.
- `cleanupOrphanedPermits` removes permits by the node id they carry, and
  `cleanupPermitsOfMissingNodes` removes old permits whose node has no row. Both keep a permit
  while its job is still RUNNING and picked by the node the permit carries. A later call removes
  it once the job is no longer RUNNING under that node.

The bundled stores record the claim in the permit's id, a name-based UUID of resource, job and
claim, so the permit table needs no claim column. Do not add a unique key on resource and job:
a job can hold one permit per claim. The capacity check and the insert must be atomic against
other acquires of the same resource. The SQL stores lock the resource-limit row, and the MongoDB
store increments a counter on it.

### Resource waiters

`ResourcePermitStore` also keeps the waiting line in `scheduler_resource_waiter` (a MongoDB
collection of the same name). Each row holds the job id, resource, priority, `wait_since` and
`lease_until`, with the index `(resource_name, priority DESC, wait_since ASC, job_id ASC)`. The
table has no foreign key. A waiter row belongs to the job's current `resource_name`: a park writes
it and a wake-up acts on it only while the job row still names that resource. The SQL stores
check this under a job-row lock taken without waiting, and a save that changes the resource takes
the same lock. MongoDB relies on the write conflict on the job document.

- `tryAcquirePermit` gives the permit only if a slot is still free after it counts the live
  waiters ahead of the caller. When it gives the permit, it deletes the caller's waiter row for
  that resource; a row the job has since written for another resource stays. A waiter is live
  while its lease is current and its job is PENDING or RUNNING. The order is priority, then
  `wait_since`, then job id. A caller with no waiter row uses its own priority, `scheduled_time`
  and id.
- On a miss, `tryAcquirePermit` parks the job in the same transaction and returns `AT_CAPACITY`.
  The park is fenced on RUNNING and the claim. It makes the job PENDING (or PAUSED in a paused
  batch), due at now plus `retry_delay_ms`, sets `last_error` and leaves attempts unchanged. It
  inserts the waiter row, or renews the lease of an existing row and keeps its `wait_since`. A
  row left from another resource is replaced with the job's own priority and due time. Use
  `ResourceWaiterLease.leaseMillis` for the lease. If the fence fails, return `SUPERSEDED` and
  write no waiter row. If the job row is locked, or no longer names the resource, the job still
  parks but gets no waiter row. The engine makes no write of its own after `AT_CAPACITY`.
- `wakeWaiters` runs in its own transaction after the release or clean-up commits. It takes the
  resource lock first, reads up to `max_concurrent` live heads, counts the permits, and sets
  `scheduled_time = wait_since` on the PENDING heads within the free slots. It returns them so the
  engine can send wake-up hints. It never waits on a job row that another transaction holds. The
  SQL stores skip that head and do not wake a later waiter in its place. They also skip a head
  whose job's `scheduled_time` changed after they read the line, so a user reschedule that commits
  in between is kept, and a head whose job no longer names the resource. MongoDB retries the
  wake-up on a write conflict.
- `findResourcesWithWaiters(after, limit)` and `deleteStaleWaiters(limit)` serve the periodic
  sweep. The first returns distinct resource names that have waiter rows, in ascending order and
  after `after` (from the first name when it is null); the engine passes the last name it saw, so
  successive sweeps page through every resource. The second deletes waiter rows whose job is gone
  or no longer PENDING, RUNNING or PAUSED. It must keep a row that a park renewed after the sweep
  selected it; the SQL stores fence the delete on the `lease_until` they read. A delete can still
  land after an acquire read the row and before its park renews it, so a park whose renew updates
  nothing inserts the row again, with the priority and `wait_since` the acquire counted with. With
  no waiters, the sweep costs one indexed read.
- A user reschedule that changes `scheduled_time` deletes the waiter row, and so does a save that
  changes the job's resource. Compare with the resource stored when the save holds the job-row
  lock, not with an earlier unlocked read. Engine reschedules keep it.
- `releasePermit`, `configureResource` and `cleanupOrphanedPermits` do not
  wake anyone. After they commit, the engine calls `wakeWaiters` for the released or configured
  resource, or runs the sweep when it does not know the resource.

The SQL stores lock the resource-limit row first. The MongoDB store increments a generation
counter on the resource document before it reads anything, so two acquires or wake-ups on one
resource always conflict and one of them retries.

### Current claim

`JobClaimStore.currentClaim(UUID)` backs `JobContext.isCurrentAttempt()`. It returns the status
and claim sequence of the job's live row, and is empty when the job is missing or has finished
(`SUCCEEDED`, `FAILED` or `CANCELED`). The method is abstract, so every store must implement it.

- Read the latest committed state, not the caller's snapshot. A job body may hold a MySQL
  `REPEATABLE READ` transaction that started before another node reclaimed the job.
- Take no locks, and do not load or decrypt the payload, params or callbacks.
- Only a claim or `tryPickUpJob` may start a new attempt, and both must increase `claim_seq`.
  Releases and other writes that set `RUNNING` keep the sequence. A whole-document `save()` must
  never change it.

`AbstractJobClaimStoreContract` checks the values; the transaction boundary is below.

### Expired signal waits

Implement `SignalStore.findTimedOutSignalJobs(now, limit, after)` as follows.

- Return at most `limit` waits for WAITING jobs with a deadline at or before `now`.
  Throw `IllegalArgumentException` if the limit is zero or negative.
- Order by earliest deadline, then by job ID. Use the same ID order on every call.
- Start at the front if `after` is null. Otherwise start strictly after its deadline and ID
  in that order, even if the job has changed or disappeared.
- Read only the four fields of `ExpiredSignalWait`. Keep the stored spelling of the signal key.
  Read the live queue version (`JobEntity.getVersion()`) together with the status and deadline.
- Include unreadable jobs. Never decode payloads, callbacks, params or other job data.
  Ratchet logs the job ID and continues with the other waits.
- Use the `SUPPORTS` transaction attribute. Throw a `RuntimeException` if the store cannot read.

Run `AbstractSignalStoreContract` to check the implementation.

### Recurring claims

`RecurringJobStore.claimRecurringExecutions(limit, nodeId, tagFilter, annotationKeys, resumeAfter, accept)`
claims due recurring masters for one poll. Custom stores must follow these rules:

- Leave out a master with the tag `recurring-annotation` unless `annotationKeys` contains its business
  key. Leave out such a master also when it has no business key. A master without the tag is not affected.
  Do this in the query, before any limit: a master that no node declares stays due forever and would
  otherwise take the place of others. Use the same rule in `findEarliestRecurringNextFire(annotationKeys)`,
  or the scheduler polls without a pause.
- Accept any number of keys. The SQL stores use one statement for each 500 keys and merge the pages,
  because SQL Server takes 2,100 parameters in one statement.
- Decode one master at a time. When a master cannot be decoded, do not claim or change it. Add it to
  `unreadable` in the result and go on with the next one.
- Call `accept` once for each decoded master. When it returns false, do not claim the master and do not
  report it. `accept` runs inside the claim, so it never calls the store.
- Masters that are unreadable or not accepted do not count towards `limit`.
- Follow the order priority descending, next fire ascending, ID ascending, and start after
  `resumeAfter` when it is not null.
- Limit the work of one claim. When you stop before the last due master and have found fewer than
  `limit`, return the last master you looked at as `resumeAfter`. Otherwise, return null.
- Treat any other decode failure of a master as a failure of that master alone, as `searchStoredRecurring`
  does. Only an outage, which `StoredDataFailure.classify` returns as `OUTAGE`, is not about one master:
  for example `KeyProviderUnavailableException` or a database error. Let it fail the whole claim and leave
  no lease behind.
- Do not let the field that fails first decide. Rank the other protected values of the master as
  `searchStoredRecurring` does, unless the first failure is a removed key or damaged ciphertext. A master
  with a removed key or damaged ciphertext in any of them is unreadable, even when the key service is down.
  An outage in a later value fails the claim, even when an earlier value is unknown, comes from a newer
  Ratchet version or fails for another reason.

The SQL stores and the MongoDB store share `run.ratchet.store.util.RecurringScan` for these rules, and a
custom store can use it too. `AbstractUnreadableRecurringScheduleContract` and
`AbstractRecurringJobStoreContract` check them.

`findRecurringAnnotationKeys()` returns the business keys of all live masters with that tag. Read nothing
else, so that one master that cannot be decoded does not hide the others. The engine uses the keys to log
the schedules that the node does not declare.

### Recurring registration and execution targets

When application registration reconciles a recurring definition with the same execution target,
the engine calls `RecurringJobStore.updateRecurringPreservingExecutionTarget(...)`. Bundled
stores leave the target field out of the update so its stored spelling or a concurrent target
change survives. Recurring support remains optional. Custom stores that provide
`RecurringJobStore` must implement this method and rebuild before upgrading. Omit the target from
the atomic update or preserve the current target under the same write lock. Use
`updateRecurring(...)` for explicit replacement or clearing.

Both update methods keep the stored `next_fire` when the stored cron expression and time zone equal
the new ones. Otherwise they write the `nextFire` of the given definition. Decide this from the
current row in the same atomic write. The engine reads the schedule without a lock, so another node
can start the due run before the update. If the update wrote the old fire time back, that run would
start a second time. Do not change whether the schedule is paused.
`AbstractRecurringJobStoreContract` checks the fire time rule, and
`AbstractJpaRecurringClaimConcurrencyContract` checks an update that waits for a claim to commit.

### Recurring tags

Tags decide which nodes may run a recurring schedule. The tag `recurring-annotation` marks the schedules
of `@Recurring` methods: only a node that declares the method fires them, and the optional startup cleanup
may delete them. A custom `RecurringJobStore` must therefore keep the stored tags equal to the latest
registration:

- `createRecurring(...)`, `updateRecurring(...)` and `updateRecurringPreservingExecutionTarget(...)`
  receive the complete tag set. Replace the stored tags with it in the same transaction as the
  definition. An empty list removes every tag.
- Both update methods return `true` when the schedule exists, even if the new values equal the stored
  ones. Two nodes can apply the same change, and the second one must not fail.
- `replaceRecurringTags(expected, tags)` takes the definition the engine read. Find the schedule by
  `expected.id()`. Return an empty result if it is missing. Change only the tags and only when
  `stored.sameTemplate(expected)` is true. Make the check and the write atomic, and check the current
  row, not a transaction snapshot. Otherwise the engine can retry without end. A change to
  `next_fire` alone still allows the update. Never write `next_fire`. Return the stored definition
  even if the template differs. The engine uses it to retry registration.
- `cancelOrphanedRecurringAnnotationJobs(...)` must check the tag again while it holds the schedule, for
  example with a locking read after the row lock. Application code may have just taken the schedule
  over and removed the tag.

`AbstractRecurringJobStoreContract` checks the replacement rules. For SQL stores,
`AbstractJpaRecurringClaimConcurrencyContract` also checks the race between the cleanup and a takeover,
and the race between two registrations.

### Skipping overlapping runs

A schedule with `RecurringOverlapPolicy.SKIP` starts no run while an earlier one is active. Only the
store can decide this safely, so `RecurringJobStore` has two parts for it:

- `supportsOverlapPolicy(policy)` returns true only for `ALLOW` unless you override it. When it returns false for
  `SKIP`, the engine refuses to register such a schedule and throws `UnsupportedOperationException`.
  Return true only if your store follows the rules below.
- `commitRecurringExecutions(plans)` returns the ids of the schedules whose run it did not create
  because an earlier run is active. Return an empty set when there are none. The engine counts and
  logs them.

Store `RecurringJobDefinition.overlapPolicy()` with the schedule, and read a schedule without a stored
value as `ALLOW`. For each plan whose `skipsWhileRunActive()` is true:

- Check that the claim is still valid first. Then look for a job with the same
  `recurringMasterId` that is not `SUCCEEDED`, `FAILED` or `CANCELED`. Do both in the transaction that
  inserts the runs.
- The check must see every run that was committed before the claim. A plain read at an isolation level
  such as `REPEATABLE READ` can miss one. The bundled MySQL store compares the `next_fire` of the locked row with
  the one its snapshot shows, and leaves the schedule for the next poll when they differ.
- If you find an active run, insert nothing for this plan. Still advance or archive the schedule, and
  still commit the other plans.
- Give this check an index. Finished runs of a schedule stay in the job table until they are
  archived, and there can be many of them.

`AbstractRecurringJobStoreContract` checks these rules, and
`AbstractJpaRecurringClaimConcurrencyContract` checks the race between two nodes on SQL stores.

### LockStore is a best-effort lease

`LockStore` coordinates cluster work with expiring leases. It is not a strict-exclusive lock and it
does not issue fencing tokens. Every implementation and caller must preserve these rules:

- Acquisition for one lease name is atomic. While a lease is live, at most one racing caller may
  observe success. An expired lease must be reclaimable without cooperation from the old holder.
- The engine normalizes names for new leases. If a custom store previously retained outer Unicode
  whitespace on lease names, stop the older callers that can acquire or renew those leases. Release
  the leases or let them expire before starting the upgraded callers. Bundled stores already remove
  that whitespace. Inactive-node cleanup uses the exact stored identity.
- `unlock()` must verify ownership and must be a no-op for a stale or different owner.
- `renewLock()` must verify ownership atomically with the expiry update. A `false` result means the
  caller has lost the lease and must stop the protected work.
- `releaseLeaseFromInactiveNode(name, storedOwner, cutoff)` is optional. The default returns
  `Optional.empty()`, and Ratchet waits for normal lease expiry. Supporting stores compare the
  exact stored lease name and owner ID. Check that the owner's heartbeat is strictly before the
  cutoff and remove the exact lease in the same write transaction. Serialize the check and deletion
  with heartbeat updates, for example by locking the owner's node row until commit. Return
  `Optional.of(true)` only when the lease was removed and `Optional.of(false)` when the guard
  fails, including when the heartbeat is missing.
- A previous holder can still commit after its lease expires and another node acquires it. Callers
  must therefore make protected writes idempotent under overlap with a later holder.
- Implementations should derive expiry from the store's server-side clock, not a client clock that
  can drift, and must be thread-safe.

`AbstractLockStoreContract` verifies acquisition, ownership, renewal, and expiry behavior. It does
not turn the lease into a fencing primitive; applications that require stale-writer exclusion need
a monotonic token checked atomically by every protected write, which is outside this SPI.

### Transaction boundaries are part of the store contract

Persistence methods on the mandatory and optional store interfaces state a transaction attribute
in their Javadoc. Do not infer the boundary from the method name:

| Attribute | Implementor obligation |
|-----------|------------------------|
| `SUPPORTS` | A read may join an existing transaction and must not require a new write transaction. A concrete provider may use a stronger boundary when needed for safe connection lifecycle, provided the observable read contract is preserved. |
| `REQUIRED` | The mutation and all related statements must be atomic. It joins a caller transaction when the persistence model supports that, or starts the store's equivalent unit of work. |

A separate JPA conformance profile strengthens six cluster-liveness methods and one read. A JPA
store must have a class-level `@Transactional(REQUIRED)` default and put
`@Transactional(REQUIRES_NEW)` on:

- `tryLock`, `unlock`, and `renewLock`;
- `upsertHeartbeat`;
- `deleteInactiveNodesSince`;
- `deleteInactiveNodesByIds`; and
- `currentClaim`.

For a JPA-backed store, this concrete profile is the requirement to follow even though the general
SPI descriptions classify these mutations as `REQUIRED`.

The liveness operations must commit independently so another node sees lease and heartbeat
changes as soon as the call returns, and an outer rollback cannot undo liveness state.
`currentClaim` needs its own transaction so it reads fresh data rather than the caller's snapshot. The conditional
`AbstractJobStoreTransactionBoundaryContract` checks the annotations for JPA stores. A document
store that provides the same independent-commit behavior through one atomic operation is exempt
from that annotation contract.

### Implementing a Custom Store

```java
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.id.UuidV7Factory;
// ... other entity imports

import java.util.UUID;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.interceptor.Interceptor;

@Alternative
@Priority(Interceptor.Priority.APPLICATION)
@ApplicationScoped
public class CustomDocumentJobStore implements JobStore {

    @Inject
    private MongoDatabase database;

    // --- JobCrudStore ---

    @Override
    public JobEntity save(JobEntity job) {
        MongoCollection<Document> collection = database.getCollection("ratchet_jobs");
        if (job.getId() == null) {
            job.setId(UuidV7Factory.create());
            Document doc = toDocument(job);
            collection.insertOne(doc);
        } else {
            Document doc = toDocument(job);
            collection.replaceOne(eq("_id", job.getId()), doc);
        }
        return job;
    }

    @Override
    public Optional<JobEntity> findById(UUID id) {
        Document doc = database.getCollection("ratchet_jobs")
            .find(eq("_id", id))
            .first();
        return Optional.ofNullable(doc).map(this::toJobEntity);
    }

    // --- JobClaimStore ---

    @Override
    public List<JobEntity> claimNextBatch(int limit, String nodeId) {
        // Use MongoDB findOneAndUpdate with atomic status transition
        // PENDING → RUNNING, set ownedBy = nodeId
        List<JobEntity> claimed = new ArrayList<>();
        for (int i = 0; i < limit; i++) {
            Document doc = database.getCollection("ratchet_jobs")
                .findOneAndUpdate(
                    and(eq("status", "PENDING"),
                        lte("scheduledAt", Instant.now())),
                    combine(
                        set("status", "RUNNING"),
                        set("ownedBy", nodeId),
                        set("startedAt", Instant.now())),
                    new FindOneAndUpdateOptions()
                        .sort(ascending("priority", "scheduledAt"))
                        .returnDocument(ReturnDocument.AFTER));
            if (doc == null) break;
            claimed.add(toJobEntity(doc));
        }
        return claimed;
    }

    // ... implement the remaining core JobStore methods. Add an optional capability only when your
    // backend supports it — e.g. `implements JobStore, SignalStore` — and the engine will probe
    // for it through capability(); leave it off and the dependent feature stays disabled.
}
```

### Validating with the TCK

The published store SPI Technology Compatibility Kit (TCK) provides abstract test contracts for the core surface and for each optional capability. A capability contract is conditional: it runs against a store that advertises the capability and is reported `N/A` against one that does not, so a core-only store stays conformant. Each contract base implements `JobStoreContractFixture`, so to validate your custom store you extend the contract and supply the fixture methods (`store()`, `newPendingJob()`, `newBatchParentJob()`, `cleanupStore()`):

```java
import run.ratchet.tck.store.JobStoreContractFixture;
import run.ratchet.tck.store.AbstractJobCrudStoreContract;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;

// 1. Implement the fixture
public class MongoStoreFixture implements JobStoreContractFixture {

    private final CustomDocumentJobStore store;

    public MongoStoreFixture(MongoDatabase database) {
        this.store = new CustomDocumentJobStore(database);
    }

    @Override
    public JobStore store() {
        return store;
    }

    @Override
    public JobEntity newPendingJob() {
        JobEntity job = new JobEntity();
        job.setTags(List.of("test-" + UUID.randomUUID()));
        job.setStatus(JobStatus.PENDING);
        // ... set required fields
        return job;
    }

    @Override
    public JobEntity newBatchParentJob() {
        JobEntity job = newPendingJob();
        job.setJobType(JobExecutionType.BATCH_PARENT);
        return job;
    }

    @Override
    public void cleanupStore() {
        // Drop test collections or delete test data
    }
}

// 2. Extend TCK contracts. AbstractJobCrudStoreContract implements
// JobStoreContractFixture, so the test class supplies the fixture methods directly,
// delegating to the helper above.
class MongoJobCrudStoreTest extends AbstractJobCrudStoreContract {

    private final MongoStoreFixture fixture = new MongoStoreFixture(testDatabase);

    @AfterEach
    void cleanup() {
        fixture.cleanupStore();
    }

    @Override
    public JobStore store() {
        return fixture.store();
    }

    @Override
    public JobEntity newPendingJob() {
        return fixture.newPendingJob();
    }

    @Override
    public JobEntity newBatchParentJob() {
        return fixture.newBatchParentJob();
    }

    @Override
    public void cleanupStore() {
        fixture.cleanupStore();
    }
}
```

The TCK includes abstract contracts for each store sub-interface:

| TCK Contract | Tests |
|-------------|-------|
| `AbstractJobCrudStoreContract` | save, find, update, delete operations |
| `AbstractJobClaimStoreContract` | Atomic claiming, concurrent claim safety |
| `AbstractJobTerminalStoreContract` | Terminal success, failure, and cancellation transitions |
| `AbstractJobRetryStoreContract` | Retry scheduling |
| `AbstractJobPauseStoreContract` | Pause and resume transitions |
| `AbstractJobBatchStatusStoreContract` | Non-terminal status and batch/orphan operations |
| `AbstractJobBulkStoreContract` | Bulk recovery, stale job detection |
| `AbstractBatchStoreContract` | Batch progress tracking |
| `AbstractEventOutboxStoreContract` | Atomic completion rows, cutoff reads, bounded idempotent deletion |
| `AbstractTransactionalCompletionStoreContract` | `settleClaim()`, claim-specific outcome resolution, success claim copy, current planning reads, and claim state writes in the caller's transaction (SQL stores) |
| `AbstractLockStoreContract` | Lock acquire, release, expiry |
| `AbstractNodeStoreContract` | Node registration, heartbeat, dead node detection |
| `AbstractArchiveStoreContract` | Job archiving and retrieval |
| `AbstractJobAuditStoreContract` | Execution history + per-job log persistence |
| `AbstractJobAnalyticsStoreContract` | Analytics/aggregation queries |
| `AbstractTagStoreContract` | Tag-based job queries |
| `AbstractWorkflowConditionStoreContract` | Workflow condition evaluation |
| `AbstractResourcePermitStoreContract` | Permit acquire and release, waiting order, park and wake-up |
| `AbstractDualWriteInvariantContract` | Cross-store invariants for dual hot/cold write paths |
| `AbstractReadOnlyDatabaseContract` | Writes refused by a [read-only database](../concepts/persistence.md#read-only-databases) are reported as `RatchetTransientStoreException` and succeed later. Needs a test database that can be made read-only and writable again |

Run every required contract and every conditional contract that applies to the store. The generated
report must have no failed or missing required contract before the store earns the "Ratchet Store
Compatible" label. API and Jakarta-runtime compatibility are separate tiers; follow
[Adopting the TCK](/conformance/adopting-the-tck) for their runtime bridge and deployment seams.

### Adding the TCK Dependency

```xml
<dependency>
    <groupId>run.ratchet</groupId>
    <artifactId>ratchet-tck-store</artifactId>
    <version>0.7.0</version>
    <scope>test</scope>
</dependency>
```

## Implementation Checklist

When implementing any SPI:

- [ ] **Thread safety** -- All SPI implementations are called from multiple threads concurrently. Use `@ApplicationScoped` (one instance, must be thread-safe) or ensure your instance handles concurrent access.

- [ ] **CDI proxy compatibility** -- If your implementation is `@ApplicationScoped`, include a protected no-arg constructor for the CDI proxy:

```java
@ApplicationScoped
public class MySpi implements SomeRatchetSpi {

    // Required by CDI proxy
    protected MySpi() {
        this.dependency = null;
    }

    @Inject
    public MySpi(SomeDependency dependency) {
        this.dependency = dependency;
    }
}
```

- [ ] **Null safety** -- Check the Javadoc for null contracts. Most SPI methods have non-null parameters, but exceptions may have null messages.

- [ ] **Exception handling** -- SPI methods should throw the documented exception types. Unexpected exceptions may cause the engine to fail jobs rather than retrying.

- [ ] **Lifecycle** -- Use `@PostConstruct` for initialization and `@PreDestroy` for cleanup (closing connections, shutting down thread pools).

- [ ] **Testing** -- Unit test your implementation in isolation, then integration test it within a CDI container to verify wiring.

## Quick Reference: SPI to Default Mapping

| SPI Interface | Default Implementation | CDI Scope | Module |
|---------------|----------------------|-----------|--------|
| `RatchetConfigSource` | Overlay for `RatchetOptionsFactory.fromEnvironment(...)` when the application's own config platform fronts env vars / MP Config | Optional `@ApplicationScoped` application bean | application |
| `JobInvocationResolver` | `DefaultJobInvocationResolver` | `@ApplicationScoped` | ratchet |
| `ResultPersistenceStrategy` | `DefaultResultPersistenceStrategy` | `@ApplicationScoped` | ratchet |
| `ExecutionTuningProvider` | `DefaultExecutionTuningProvider` | `@ApplicationScoped` | ratchet |
| `PollingStrategyProvider` | `DefaultPollingStrategyProvider` | `@ApplicationScoped` | ratchet |
| `CircuitBreakerConfigProvider` | `DefaultCircuitBreakerConfigProvider` | `@ApplicationScoped` | ratchet |
| `SchedulerLifecycleHook` | No default hook | Optional `@ApplicationScoped` alternative | application |
| `RetryPolicy` | `DefaultRetryPolicy` | `@ApplicationScoped` | ratchet |
| `ResilienceStrategy` | `DefaultResilienceStrategy` | Produced by `RatchetProducer` | ratchet |
| `MetricsCollector` | `NoOpMetricsCollector` | `@ApplicationScoped` | ratchet-api |
| `JobLoggerFactory` | `DefaultJobLoggerFactory` | `@ApplicationScoped` | ratchet |
| `StartupCoordinator` | `StoreBackedStartupCoordinator` | `@ApplicationScoped` | ratchet |
| `ClassPolicy` | `PackagePrefixClassPolicy` | Produced by `RatchetProducer` | ratchet |
| `BeanResolver` | `CdiBeanResolver` | `@ApplicationScoped` | ratchet |
| `ExecutorProvider` | `DefaultExecutorProvider` | `@ApplicationScoped` | ratchet |
| `NodeIdentityProvider` | `DefaultNodeIdentityProvider` | Produced by `RatchetProducer` | ratchet |
| `ClusterCoordinator` | `NoOpClusterCoordinator` | `@ApplicationScoped` | ratchet |
| `ErrorSanitizer` | `DefaultErrorSanitizer` | Produced by `RatchetProducer` | ratchet |
| `JobStore` | MySQL / PostgreSQL / Oracle / SQL Server / MongoDB | `@ApplicationScoped` | ratchet-store-* |

Single-job `JobCrudStore.create()` must also reserve its idempotency key without a raising
insert. A held key throws `DuplicateIdempotencyKeyException`, writes no job data, and releases
any business-key reservation made by that call. The caller's transaction stays usable. Exempt
both reservation exceptions from transaction rollback. Keep the lock order: business key,
idempotency key, cold row, hot row. Bulk child inserts retain their ordinary insert behavior.

`AbstractIdempotencyKeyReservationContract` verifies held-key cleanup, a subsequent committed
write in the caller's transaction, and concurrent winner commit and rollback outcomes. SQL
subclasses must delegate the owner-transaction and lock-wait hooks as for the business-key contract.

## Cancel attribution

Each store records which claim a cancel ended. SQL stores use the nullable
`canceled_claim_seq` column. MongoDB uses a field with the same name.
A cancel of a RUNNING job records its live claim sequence in the same transaction.
A cancel of any other status records null. A transition out of CANCELED clears the value.
Whole-document saves preserve an existing attribution.

`JobCrudStore.wasCanceledUnderClaim(id, claimSeq)` returns true only for a CANCELED job
whose recorded cancel claim matches the positive sequence supplied. Missing jobs and
null recorded claims return false. Jobs canceled before this field was added have no
attribution. Their attempts retain their execution records and any hold expires normally.

`TransactionalCompletionStore.terminalOutcome` returns CANCELED only when the cancel
ended the supplied claim. Other cancels return SUPERSEDED.
