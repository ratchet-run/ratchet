---
title: Configuration
description: Configure Ratchet on Jakarta EE with a RatchetOptions producer, store resources, common options, per-job execution targets, the configuration source chain and SPI overrides.
---

# Configuration

:::tip Spring Boot and Micronaut
For the starter-based setup and `application.properties`, use the [Spring Boot guide](/deployment/spring-boot). For Micronaut, use the [Micronaut guide](/deployment/micronaut). The CDI producer examples below apply to Jakarta EE.
:::

Tuning Ratchet for your deployment.

Ratchet's Jakarta EE configuration model is CDI-first:

- Produce exactly one `@ApplicationScoped RatchetOptions` bean (**required**). If absent, CDI fails deployment with `UnsatisfiedResolutionException` and the scheduler never starts.
- Produce store resources, such as `EntityManager`, `MongoDatabase`, and managed executors, as normal CDI resources.
- Replace behavioral extension points with CDI `@Alternative` beans.

The producer may either build options programmatically (see [RatchetOptions Producer](#ratchetoptions-producer) below) or read env vars + MicroProfile Config via `RatchetOptionsFactory.fromEnvironment()` (see [Source Chain](#source-chain) below). See the canonical [Configuration](/getting-started/configuration) page for a deeper walkthrough.

## RatchetOptions Producer

```java
import run.ratchet.api.RatchetOptions;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

@ApplicationScoped
public class AppSchedulerConfig {

    @Produces
    @ApplicationScoped
    RatchetOptions ratchetOptions() {
        return RatchetOptions.builder()
            .polling(p -> p.batchSize(100).minDelayMs(500).burstDelayMs(100))
            .execution(e -> e.maxConcurrency("SINGLE", 32).maxConcurrency("BATCH_CHILD", 64))
            .node(n -> n.heartbeatIntervalSeconds(10).orphanGraceSeconds(90))
            .maintenance(m -> m.jobRetentionDays(30).logRetentionDays(14))
            .build();
    }
}
```

This object is immutable and container-scoped. It avoids static runtime configuration, survives redeploys, and lets multiple applications in the same server use different settings. See [Configuration](/getting-started/configuration) for the env-driven alternative.

## Store Resources

Keep store wiring Jakarta EE native. Configure the resources themselves with CDI instead of encoding connection details in scheduler properties.

```java
@Produces
@ApplicationScoped
MongoDatabase ratchetMongoDatabase(MongoClient client) {
    return client.getDatabase("ratchet");
}
```

SQL stores still use `RatchetEntityManagerProvider` when you need to bind Ratchet to a specific persistence unit.

```java
@Dependent
@Alternative
@Priority(Interceptor.Priority.APPLICATION)
public class OrdersRatchetEntityManagerProvider implements RatchetEntityManagerProvider {

    @PersistenceContext(unitName = "orders-pu")
    EntityManager entityManager;

    @Override
    public EntityManager getEntityManager() {
        return entityManager;
    }
}
```

`@Alternative` and `@Priority` make CDI choose this provider over the store's default one. Make the provider `@Dependent` and keep it free of state and side effects. During startup, Ratchet may create and discard one instance to check that the server can already inject the persistence context. If the provider gets its `EntityManager` from another bean, make that bean `@Dependent` too. If a producer method creates the provider, leave the produced provider `@Dependent` and declare the method in a `@Dependent` class.

## Common Options

| Builder path | Default | Purpose |
|---|---:|---|
| `polling.batchSize(50)` | `50` | Jobs claimed per poll cycle |
| `polling.minDelayMs(2000)` | `2000` | Minimum poll interval |
| `polling.maxDelayMs(10000)` | `10000` | Maximum adaptive poll interval |
| `execution.maxConcurrency("SINGLE", 20)` | `20` | Worker concurrency for one-off jobs |
| `execution.maxConcurrency("BATCH_CHILD", 30)` | `30` | Worker concurrency for batch children |
| `execution.defaultThreadingMode(PLATFORM)` | `PLATFORM` | Pool a job runs on when it sets no target of its own |
| `execution.virtualExecutorJndi(name)` | _(none)_ | Adds a second managed executor as the virtual pool; absent means virtual-targeted jobs fall back to platform |
| `execution.virtualCounterAccounting(false)` | `false` | Opt the virtual pool into counter-based backpressure instead of a bounded semaphore |
| `node.heartbeatIntervalSeconds(10)` | `10` | Node heartbeat interval |
| `node.orphanGraceSeconds(60)` | `60` | Grace period before reclaiming orphaned work; at least 3 times the heartbeat interval |
| `maintenance.jobRetentionDays(90)` | `90` | Completed-job retention before archiving |
| `maintenance.logSaveEnabled(boolean)` | `false` | Save default job logger lines |
| `maintenance.logMinLevel(String)` | `INFO` | Lowest saved level |
| `maintenance.logRetentionDays(30)` | `30` | Per-job log retention |
| `payload.maxPayloadKb(100)` | `100` | UTF-8 serialized job payload cap in 1024-byte units, before encryption/store overhead |
| `payload.maxResultBytes(65536)` | `65536` | Persisted result JSON cap; `0` disables truncation |
| `store.priorityBoostIntervalMinutes(15)` | `15` | Starvation-prevention priority boost interval |
| `store.mariadbSnapshotIsolationHint(true)` | `true` | On MariaDB, run Ratchet's own statements with `innodb_snapshot_isolation` off. See [MariaDB](/deployment/mysql#mariadb) |

## Per-job execution target

A job picks its pool with `.virtual()` or `.platform()` on the builder; calling neither inherits `default-threading-mode`. The label selects a configured executor, not a guaranteed thread type. In Jakarta EE, set `ratchet.worker.virtual-executor-jndi` to a second managed executor to enable the virtual pool. In Spring Boot, `spring.threads.virtual.enabled=true` enables the virtual pool on Java 21+ and makes it the default unless `ratchet.worker.default-threading-mode` is set explicitly. Without a virtual pool, a `.virtual()` job runs on platform instead, recorded with a one-time log warning and the `ratchet.execution.target.fallback` metric. The metric increments for each affected job occurrence; the warning is emitted once per distinct requested target.

Whether the virtual pool's threads are actually virtual is the container's decision. Pointing `virtual-executor-jndi` at an `@ManagedExecutorDefinition(virtual = true)` is a request the runtime may ignore: GlassFish 8 honors it, while WildFly 41 binds the executor but still runs jobs on platform threads. Jakarta exposes no API to check this at runtime, so Ratchet can neither warn about it nor guarantee it. Confirm against your container's documentation.

### Retired virtual-thread setting

`ratchet.worker.use-virtual-threads` (and `RATCHET_WORKER_USE_VIRTUAL_THREADS`) is retired and ignored. `RatchetOptionsFactory` logs a warning whenever either form is present. Choose the default execution target with `ratchet.worker.default-threading-mode` instead; configure the virtual executor as described above for Jakarta EE, or use Spring Boot's `spring.threads.virtual.enabled` for its virtual pool.

## Source Chain

For container deployments, write a producer that reads `RATCHET_*` environment variables and MicroProfile Config via `RatchetOptionsFactory.fromEnvironment()`:

```java
@ApplicationScoped
public class AppSchedulerConfig {

    @Produces
    @ApplicationScoped
    RatchetOptions ratchetOptions() {
        return RatchetOptionsFactory.fromEnvironment();
    }
}
```

Pass a `RatchetConfigSource` to overlay a platform-specific source ahead of the ambient chain:

```java
@ApplicationScoped
public class AppSchedulerConfig {

    @Inject PlatformRatchetConfigSource platformSource;

    @Produces
    @ApplicationScoped
    RatchetOptions ratchetOptions() {
        return RatchetOptionsFactory.fromEnvironment(platformSource);
    }
}

@ApplicationScoped
public class PlatformRatchetConfigSource implements RatchetConfigSource {

    @Override
    public Optional<String> get(String propertyName, String environmentVariable) {
        return platformConfig.lookup(propertyName)
            .or(() -> platformConfig.lookup(environmentVariable));
    }
}
```

The env lookup recognizes canonical `RATCHET_*` environment variable names and `ratchet.*` property names, such as `ratchet.poller.batch-size`. See the source-derived [Configuration reference](/deployment/configuration-reference) for the complete catalog and defaults.

## SPI Overrides

Security and behavior extension points are CDI beans, not class names in properties.

| SPI | Default | What to override |
|---|---|---|
| `ClassPolicy` | Empty package allowlist; startup fails fast | Allowed application packages |
| `ErrorSanitizer` | Common PII and credential redaction | Domain-specific redaction |
| `MetricsCollector` | No-op | Micrometer or another metrics backend |
| `ExecutorProvider` | Jakarta Concurrency managed executors | Custom managed executors or standalone tests |
| `ResilienceStrategy` | Built-in circuit breaker | External resilience library |

## See also

- [Getting Started configuration](/getting-started/configuration)
- [Configuration reference](/deployment/configuration-reference)
- [Runtime setup](/deployment/installation)
- [Troubleshooting](/troubleshooting/common-issues)
