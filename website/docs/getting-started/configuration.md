---
sidebar_position: 5
title: Configuration
description: CDI producer setup, beans.xml requirements, and the required RatchetOptions bean
---

# Configuration

:::tip Spring Boot and Micronaut
For the starter-based setup and `application.properties`, use the [Spring Boot guide](/deployment/spring-boot). For Micronaut, use the [Micronaut guide](/deployment/micronaut). The CDI producer examples below apply to Jakarta EE.
:::

Ratchet is designed to run in Jakarta EE without static global configuration. CDI owns the runtime objects, Ratchet consumes one immutable `RatchetOptions` bean that your application produces, and store-specific resources remain normal CDI resources.

:::important Required producer
Your application **must** produce exactly one `@ApplicationScoped RatchetOptions` bean. If no producer is found, CDI fails deployment with `UnsatisfiedResolutionException` and the scheduler never starts. This is the intended kill-switch for deployments that pull `ratchet` onto the classpath without wanting it active. There is no automatic fallback chain.
:::

## How Ratchet bootstraps

Two CDI beans drive startup:

| Bean | Role |
|---|---|
| `RatchetProducer` | Produces the internal scheduler components that combine options with injectable dependencies |
| `RatchetLifecycle` | Starts pollers, recurring scheduling, recovery timers, retention tasks, and cluster wakeup listeners |

Ratchet starts in two steps:

1. During CDI startup, it checks the `@Recurring` declarations and installs the payload serializer, the masking policy and payload encryption. This step does not use the database.
2. It then starts the engine: lifecycle hooks such as schema migration, node registration, pollers, recurring scheduling and recovery timers. With a SQL store, this step needs a working `EntityManager`.

Ratchet runs the second step as soon as the server can inject the persistence context into the store's entity-manager provider. WildFly, and Open Liberty for a WAR, can do this during CDI startup, so the engine starts there. GlassFish and Payara send the CDI startup event to library JARs before the web module's environment exists, so the engine starts a moment later, from a servlet listener that the `ratchet` JAR adds to the web module. In both cases an error while starting the engine fails the deployment. Registering the `@Recurring` schedules is the exception: Ratchet makes the first attempt while it starts, and if that attempt fails, it logs the error and retries in the background, so the deployment still succeeds.

If your application submits a job or delivers a signal before the engine has started, for example from its own `@Initialized(ApplicationScoped.class)` observer, that call starts the engine first. If the server cannot inject the persistence context at that point, the call fails with `Ratchet has not started yet`.

In a web module, Ratchet stops the engine when the module stops, from the servlet listener that the `ratchet` JAR adds, while the module's resources are still there. Where that listener does not run, Ratchet stops during CDI shutdown. That happens in an EAR without a web module, and on Open Liberty when the `ratchet` JAR is in the EAR's `lib` folder. Code that runs after the engine has stopped, for example another listener's `contextDestroyed` method or a `@PreDestroy` method, gets `Ratchet has stopped` when it submits a job. On shutdown, components stop in reverse order and static caches are cleared to release classloader references.

### Starting Ratchet in an EAR

When Ratchet is in the EAR's `lib/` folder, how it starts depends on the server:

| Server | What starts Ratchet |
|---|---|
| WildFly | Ratchet starts on its own |
| GlassFish 8 or Payara 6/7, EAR with a web module | The web module, when it starts |
| Payara 6/7, EAR without a web module | Your code calls `RatchetLifecycle.start()` |
| Open Liberty | Your code calls `RatchetLifecycle.start()`. Open Liberty does not run servlet initializers from the EAR's `lib/` folder |
| GlassFish 8, EAR without a web module | Not supported. Add a web module to the EAR |

On Payara 6 and 7, an EAR without an EJB module gets a separate CDI container for each web module. Ratchet then runs in the container of the web module that starts first, and the other web modules use that engine. This has limits: jobs and `@Recurring` methods whose classes exist only in another web module cannot run, job events reach only the first module's observers, and a job submitted from another module can wait for the next poll. Ratchet logs a warning when this happens. Ratchet only sees the `PayloadEncryption`, `KeyProvider`, `PayloadMaskingPolicy` and `RatchetOptions` beans in the EAR's `lib/` folder, so keep them there. If a `RatchetOptions` producer returns different encryption settings in different web modules, Ratchet refuses to start the module whose settings differ from the first module's. To give the application one CDI container, deploy it with the Payara property `fish.payara.ear-combined-cdi-deployment=true`, or add an EJB module to the EAR:

```bash
asadmin deploy --properties fish.payara.ear-combined-cdi-deployment=true app.ear
```

With one CDI container, two web modules must not contain classes with the same name.

Call `start()` from a `@Startup @Singleton` EJB or from an `@Initialized(ApplicationScoped.class)` observer in a web module:

```java
@Startup
@Singleton
public class RatchetStarter {

    @Inject
    RatchetLifecycle ratchet;

    @PostConstruct
    void start() {
        ratchet.start();
    }
}
```

`start()` runs outside the caller's transaction, and you can call it more than once. If the engine cannot start, `start()` throws and the deployment fails. A failed `@Recurring` registration does not make it throw: Ratchet logs it and retries. If nothing has started Ratchet 30 seconds after CDI startup, it logs an error that names `RatchetLifecycle.start()`.

### Connection pools on GlassFish and Payara

GlassFish 8 and Payara 6 and 7 remove a connection pool that the application defines in `glassfish-resources.xml` when the application stops. A pool in a WAR's `WEB-INF/glassfish-resources.xml` is still there when Ratchet stops the engine, so Ratchet hands back the claims of jobs that are still running.

A pool in an EAR's `META-INF/glassfish-resources.xml` is removed before any module of the EAR stops. Ratchet then cannot hand back those claims. The jobs stay `RUNNING` until another node's orphan recovery takes them back, which counts as a crash. A poll at that moment also makes the server build the pool again, and the new pool's idle connections stay open. In an EAR, define the data source in one of these ways instead:

- With `@DataSourceDefinition` on a class in the web module. The server keeps this data source working while Ratchet stops.
- With `<data-source>` in `application.xml`, on Payara only. GlassFish 8 looks up the persistence unit's data source before it creates the ones in `application.xml`, so the EAR does not deploy.
- As a server-level pool created with `asadmin`, as the [database setup guide](/deployment/database-setup#payara-glassfish) shows. Undeploying the application does not remove it.

## beans.xml

Ratchet's CDI beans use annotated discovery. Jakarta CDI 4.0 works without a `beans.xml` in most applications. If you define one, keep discovery mode as `annotated` or `all`:

```xml
<!-- src/main/webapp/WEB-INF/beans.xml -->
<?xml version="1.0" encoding="UTF-8"?>
<beans xmlns="https://jakarta.ee/xml/ns/jakartaee"
       xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
       xsi:schemaLocation="https://jakarta.ee/xml/ns/jakartaee
           https://jakarta.ee/xml/ns/jakartaee/beans_4_0.xsd"
       bean-discovery-mode="annotated">
</beans>
```

If you use `@CircuitBreakerProtected`, enable its interceptor:

```xml
<beans xmlns="https://jakarta.ee/xml/ns/jakartaee"
       xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
       xsi:schemaLocation="https://jakarta.ee/xml/ns/jakartaee
           https://jakarta.ee/xml/ns/jakartaee/beans_4_0.xsd"
       bean-discovery-mode="annotated">
  <interceptors>
    <class>run.ratchet.ri.cdi.CircuitBreakerInterceptor</class>
  </interceptors>
</beans>
```

## RatchetOptions

You have two idiomatic ways to produce `RatchetOptions`. Pick one per application.

### Option A: Environment-driven producer

For container deployments, the smallest viable producer reads `RATCHET_*` environment variables (and MicroProfile Config, if present) via `RatchetOptionsFactory.fromEnvironment()`:

```java
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptionsFactory;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

@ApplicationScoped
public class SchedulerConfiguration {

    @Produces
    @ApplicationScoped
    RatchetOptions ratchetOptions() {
        return RatchetOptionsFactory.fromEnvironment();
    }
}
```

With zero arguments, `fromEnvironment()` reads exclusively from MicroProfile Config and environment variables, applying compiled-in defaults for keys absent from those sources. See [Source Chain](#source-chain) below to overlay custom `RatchetConfigSource` implementations.

### Typed overrides on top of the environment

When most settings should remain environment-tunable but a few deployment values are known in code, start from the environment-backed builder and override only those values:

```java
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptionsFactory;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

@ApplicationScoped
public class SchedulerConfiguration {

    @Produces
    @ApplicationScoped
    RatchetOptions ratchetOptions() {
        return RatchetOptionsFactory.builderFromEnvironment()
            .schema(s -> s.autoMigrate(false))
            .store(s -> s.isolationCheckMode(RatchetOptions.IsolationCheckMode.WARN))
            .execution(e -> e
                .jobExecutorJndi("java:jboss/ee/concurrency/executor/default")
                .scheduledExecutorJndi("java:jboss/ee/concurrency/scheduler/default"))
            .build();
    }
}
```

Everything else stays environment-tunable. Typed overrides win over environment and MicroProfile Config values.

### Option B: Programmatic producer

For applications that want compile-time-checked configuration without env-var round-tripping, use the builder directly:

```java
import run.ratchet.api.RatchetOptions;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;

@ApplicationScoped
public class SchedulerConfiguration {

    @Produces
    @ApplicationScoped
    RatchetOptions ratchetOptions() {
        return RatchetOptions.builder()
            .polling(p -> p.batchSize(100).minDelayMs(500).burstDelayMs(100))
            .execution(e -> e
                .maxConcurrency("SINGLE", 30)
                .maxConcurrency("BATCH_CHILD", 50)
                .defaultThreadingMode(RatchetOptions.ThreadingMode.PLATFORM))
            .node(n -> n
                .heartbeatIntervalSeconds(5)
                .orphanGraceSeconds(30))
            .maintenance(m -> m
                .jobRetentionDays(30)
                .logRetentionDays(14))
            .payload(p -> p.maxPayloadKb(200).maxResultBytes(65536))
            .build();
    }
}
```

Only produce one unqualified `RatchetOptions` bean per application. Multiple unqualified beans are treated as a deployment error because Ratchet cannot know which set of options should own the runtime.

Keep the producer method `@ApplicationScoped` so configuration sources are read once at bootstrap rather than on every injection.

## Store resources

Store resources stay container-native. Ratchet does not expect static connection configuration.

For MongoDB:

```java
@Produces
@ApplicationScoped
MongoDatabase ratchetMongoDatabase(MongoClient client) {
    return client.getDatabase("ratchet");
}
```

For SQL stores using a named persistence unit:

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

When Ratchet shares a Hibernate persistence unit with your application, Ratchet supplies
query spaces for its tables. Hibernate uses those spaces to limit cache invalidation and
to decide whether pending changes require a flush. If pending changes overlap a query
space, Hibernate can flush other changes in the same persistence context as well.
Checkpoint writes still flush before locking the claim, and operations that clear the
persistence context retain their existing flush behavior.

### Database timezone

For SQL stores, configure the JDBC connection so it agrees with the database server on UTC.
Ratchet stores `scheduled_time`, `next_fire`, and similar instants in zone-less `DATETIME` /
`TIMESTAMP` columns, and selects due work by comparing them against the database's server-side
clock (`NOW(3)` / `CURRENT_TIMESTAMP`). If the JDBC connection writes those columns in a different
zone than the server evaluates the comparison in, due jobs are claimed late (or early) by the
offset between the two zones.

Most providers avoid this automatically. Hibernate, for example, negotiates `connectionTimeZone=UTC`
with MySQL Connector/J. Others (notably EclipseLink) bind `java.sql.Timestamp` values in the JVM's
default zone, so a non-UTC application JVM against a UTC database silently skews claim timing. To
stay correct on any provider:

- **MySQL / MariaDB:** add `connectionTimeZone=UTC` to the JDBC URL (or set it as a datasource
  property).
- **PostgreSQL:** run the application JVM in UTC, or pin the connection's session time zone to UTC.
- **Any database:** running the application JVM in UTC (for example `-Duser.timezone=UTC`) also
  resolves the mismatch.

This requirement applies to the application's own datasource configuration; Ratchet ships only the
DDL, not a datasource.

## Option reference

### Polling

| Builder method | Default | Description |
|---|---:|---|
| `batchSize(int)` | `50` | Number of jobs claimed per poll cycle |
| `minDelayMs(long)` | `2000` | Minimum polling interval |
| `maxDelayMs(long)` | `10000` | Maximum polling interval when idle |
| `burstDelayMs(long)` | `500` | Polling interval under high job volume |
| `idleThreshold(int)` | `3` | Empty polls before entering idle mode |
| `deepIdleDelayMs(long)` | `30000` | Polling interval in deep idle mode |
| `claimHeadroomFactor(int)` | `0` | Extra claim headroom over current worker capacity |

### Execution

| Builder method | Default | Description |
|---|---:|---|
| `defaultThreadingMode(ThreadingMode)` | `PLATFORM` | Pool a job runs on when it sets no target of its own |
| `jobExecutorJndi(String)` | `java:comp/DefaultManagedExecutorService` | Managed executor used for job attempts |
| `scheduledExecutorJndi(String)` | `java:comp/DefaultManagedScheduledExecutorService` | Managed scheduled executor used for timers and maintenance |
| `threadFactoryJndi(String)` | `java:comp/DefaultManagedThreadFactory` | Managed thread factory used by release retries and coordinator adapters |
| `releaseThreads(int)` | `2` | Release pool threads, at least 1; `ratchet.worker.release-threads` / `RATCHET_WORKER_RELEASE_THREADS`. Also runs hard-timeout writes and state flushes; each thread can hold a database connection |
| `missingTargetGraceSeconds(long)` | `3600` | How long a job waits for a node that has its class, method, callback or workflow condition, or that can decode its stored data. Encrypted data that cannot be read when a node loads the job does not use it; `0` turns the wait off; `ratchet.execution.missing-target-grace-seconds` / `RATCHET_EXECUTION_MISSING_TARGET_GRACE_SECONDS`. See [Deploy new job classes](../deployment/rolling-upgrades.md#deploy-new-job-classes) |
| `virtualExecutorJndi(String)` | _(none)_ | Adds a second managed executor as the virtual pool; absent means virtual-targeted jobs fall back to platform |
| `virtualCounterAccounting(boolean)` | `false` | Opt the virtual pool into counter-based backpressure instead of a bounded semaphore |
| `queueSize(int)` | `100` | Reserved for custom executor implementations |
| `maxConcurrency("SINGLE", int)` | `20` | One-off job concurrency |
| `maxConcurrency("RECURRING", int)` | `5` | Recurring child concurrency |
| `maxConcurrency("BATCH_CHILD", int)` | `30` | Batch child concurrency |
| `maxConcurrency("BATCH_PARENT", int)` | `2` | Batch parent coordination concurrency |
| `maxConcurrency("CHAIN_STEP", int)` | `10` | Chain step concurrency |
| `maxConcurrency("WORKFLOW_BRANCH", int)` | `10` | Workflow branch concurrency |
| `maxConcurrency("WORKFLOW_JOIN", int)` | `10` | Workflow join concurrency |
| `virtualThreadLimit(String, int)` | unset | Backpressure limit for virtual-thread execution |
| `rateLimitPerMinute(String, int)` | unset | Most jobs of this execution type that one node admits in any 60 seconds. `0` means no limit, and a negative value throws `IllegalArgumentException`. A job that the executor then rejects still uses its slot |

### CDI shutdown

During application shutdown, Ratchet stops polling and gives accepted jobs up to 30 seconds (`PT30S`) to finish. If jobs are still running when the drain ends, Ratchet releases their claims and requests cancellation. A job that ignores cancellation keeps running after Ratchet has stopped, and it can fail if it then uses a resource that the server has removed.

Set `ratchet.lifecycle.shutdown-timeout` or `RATCHET_LIFECYCLE_SHUTDOWN_TIMEOUT` to an ISO-8601 duration such as `PT10S`. For a programmatic producer, use `RatchetOptions.builder().shutdownTimeout(Duration.ofSeconds(10))`. Use `PT0S` to skip the wait and proceed directly to shutdown cleanup. Spring Boot and Micronaut use their own `ratchet.shutdown-timeout` property.

### Node and store

| Builder method | Default | Description |
|---|---:|---|
| `nodeId(String)` | generated | Stable logical node id |
| `heartbeatIntervalSeconds(long)` | `10` | Heartbeat interval |
| `orphanGraceSeconds(long)` | `60` | Grace window before orphan recovery; at least 3 times `heartbeatIntervalSeconds` |
| `orphanScanIntervalSeconds(long)` | `300` | Orphan recovery scan cadence in seconds |
| `orphanRecoveryLeaseTtlSeconds(long)` | `30` | Orphan scan lease lifetime in seconds |
| `dynamicHeartbeatEnabled(boolean)` | `true` | Adjust heartbeat cadence by load |
| `store.isolationCheckMode(FAIL)` | `FAIL` | SQL isolation validation behavior, including SQL Server's required `READ_COMMITTED_SNAPSHOT ON` setting |
| `store.priorityBoostIntervalMinutes(15)` | `15` | Age-based priority boost interval; `0` disables boosting |
| `store.mariadbSnapshotIsolationHint(true)` | `true` | On MariaDB, run Ratchet's own statements with `innodb_snapshot_isolation` off. See [MariaDB](/deployment/mysql#mariadb) |

### Retention and payloads

| Builder method | Default | Description |
|---|---:|---|
| `dlqPurgeEnabled(boolean)` | `true` | Enable DLQ purging |
| `dlqPurgeCron(String)` | `0 0 2 * * ?` | DLQ purge schedule |
| `dlqPurgeDays(long)` | `90` | Dead-letter retention |
| `jobArchiveEnabled(boolean)` | `true` | Enable job archiving |
| `jobArchiveCron(String)` | `0 0 1 * * ?` | Archive schedule |
| `jobRetentionDays(long)` | `90` | Days to keep finished jobs. Archive rows are purged after three times this many days. |
| `jobArchiveBatchSize(int)` | `1000` | Jobs per archive batch |
| `logPurgeEnabled(boolean)` | `true` | Enable job log purging |
| `logPurgeCron(String)` | `0 30 2 * * ?` | Log purge schedule |
| `logSaveEnabled(boolean)` | `false` | Save default job logger lines |
| `logMinLevel(String)` | `INFO` | Lowest saved level |
| `logRetentionDays(long)` | `30` | Job log retention |
| `payload.maxPayloadKb(int)` | `100` | UTF-8 serialized job payload cap in 1024-byte units, measured before encryption/store overhead |
| `payload.maxResultBytes(long)` | `65536` | Persisted result cap; `0` disables truncation |

### Recurring, timeouts, and circuit breakers

| Builder method | Default | Description |
|---|---:|---|
| `recurring.batchLimit(int)` | `20` | Due recurring jobs spawned per cycle |
| `recurring.pollMs(long)` | `1000` | Recurring scheduler poll interval |
| `recurring.maxPollMs(long)` | `60000` | Maximum recurring scheduler backoff |
| `recurring.deleteUndeclaredOnStartup(boolean)` | `false` | Delete stored `@Recurring` schedules that this node's code does not declare. See [Cleanup of recurring schedules](../deployment/configuration-reference.md#cleanup-of-recurring-schedules) before you turn it on |
| `recurring.convergenceWindowSeconds(long)` | `0` | With that cleanup on, spare schedules created this many seconds before the node started |
| `timeout.softTimeoutPercent(int)` | `80` | Percent of SLA where warning fires |
| `timeout.defaultSlaSeconds(long)` | `1800` | Default job SLA timeout, 1–2147483647 seconds |
| `timeout.signalTimeoutBatchSize(int)` | `500` | Maximum waiting jobs scanned during one signal-timeout tick |
| `timeout.cancellationGraceSeconds(long)` | `0` | Seconds before the hard timeout at which `JobContext.isCancellationRequested()` turns true; `0` sets it only at the hard timeout |
| `circuitBreaker.enabled(boolean)` | `true` | Master switch for built-in circuit breakers |
| `circuitBreaker.profile(profile, builder)` | profile defaults | Per-profile thresholds |

## Source chain

When you call `RatchetOptionsFactory.fromEnvironment(...)` from inside your producer, the factory reads from this chain in order of precedence (highest first):

1. Caller-supplied `RatchetConfigSource` instances (passed as varargs)
2. MicroProfile Config, when present
3. Environment variables (canonical `RATCHET_*` names)
4. Built-in defaults

This is not a runtime fallback. Ratchet only reads it when your producer explicitly asks it to. If you use Option B (programmatic), your producer skips the chain entirely.

To overlay a platform-specific config source on top of env + MP Config, pass it as a vararg:

```java
@ApplicationScoped
public class SchedulerConfiguration {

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

For simple known-value pins, prefer typed calls on `builderFromEnvironment()` over a custom `RatchetConfigSource`; they are compile-checked and survive configuration-key renames.

The env lookup recognizes canonical `ratchet.*` property names and `RATCHET_*` environment variable names. The source-derived [Configuration reference](/deployment/configuration-reference) lists every fixed pair and its default; the website build fails if that table falls behind the typed catalog.

## SPI overrides

Override SPIs with CDI alternatives:

```java
import static jakarta.interceptor.Interceptor.Priority.APPLICATION;

@Alternative
@Priority(APPLICATION)
@ApplicationScoped
public class AppClassPolicy implements ClassPolicy {

    @Override
    public boolean isAllowed(String className) {
        return className.startsWith("com.example.");
    }
}
```

| SPI | Default | What to override |
|---|---|---|
| `RetryPolicy` | Uses job retry options | Custom retry/no-retry decisions |
| `ResilienceStrategy` | Built-in circuit breaker | External resilience library |
| `ClassPolicy` | Empty allowlist; deployment fails fast | Application package allowlist |
| `ErrorSanitizer` | Common PII and credential redaction | Domain-specific redaction |
| `ExecutionTuningProvider` | `RatchetOptions`-backed settings | Custom concurrency logic |
| `PollingStrategyProvider` | Adaptive polling strategy | Custom poll cadence |
| `ResultPersistenceStrategy` | JSON result metadata with size cap | Custom return-value persistence |
| `CircuitBreakerConfigProvider` | `RatchetOptions`-backed profile settings | Custom built-in breaker thresholds |
| `ClusterCoordinator` | No-op | Cross-node wakeups |
| `StartupCoordinator` | Store-backed startup lease | Custom startup coordination |
| `MetricsCollector` | No-op | Micrometer or another metrics backend |
| `ExecutorProvider` | Jakarta Concurrency managed executors | Custom executor ownership |
| `RatchetEntityManagerProvider` | Store default provider | Specific SQL persistence unit |
| `NodeIdentityProvider` | Hostname-based with heartbeat | Cloud-specific node identity |

## Caller principal resolution

By default, Ratchet captures the caller principal through `CallerPrincipalProvider`, a CDI bean that delegates to platform `PrincipalSource` beans. Each runtime contributes the source that fits it: the Jakarta EE distribution supplies one backed by `jakarta.security.enterprise.SecurityContext`, and the `ratchet-quarkus` extension supplies one backed by `io.quarkus.security.identity.SecurityIdentity`, so a caller authenticated through your Quarkus security stack is captured with no configuration. The Spring Boot starter supplies one backed by Spring Security's `SecurityContextHolder`, and the Micronaut integration one backed by Micronaut Security's `SecurityService`, each only when that library is on the classpath. With another security framework, define one `PrincipalSource` bean; the application's bean is used instead of the bundled one. The core engine itself references neither security API. Applications override the default by supplying an `@Alternative @Priority(APPLICATION) CallerPrincipalProvider` bean.

CDI `@Alternative` visibility can vary by container and deployment topology. An override packaged in `EAR/lib` alongside Ratchet is broadly honored, but the same override packaged in a separate subdeployment (an EJB-jar, for example) is not guaranteed visible to Ratchet's injection points on every container — WildFly-family servers and Open Liberty honor a subdeployment `@Alternative`, while Payara and GlassFish do not.

### Caller capture and the authentication mechanism

The default Jakarta EE `PrincipalSource` reads `jakarta.security.enterprise.SecurityContext`, which a container registers only when the deployment activates **Jakarta Security** — an `HttpAuthenticationMechanism`, `IdentityStore`, or a `@…AuthenticationMechanismDefinition`. Some authentication integrations fully authenticate the caller without activating Jakarta Security, so `SecurityContext` is never registered and the default Jakarta EE source records **no principal even for an authenticated caller**. WildFly's native Elytron OIDC (`web.xml` `auth-method=OIDC` via the `elytron-oidc-client` subsystem) is one such case: `HttpServletRequest.getUserPrincipal()` and `@RolesAllowed` work normally, but `SecurityContext` is not resolvable.

If your deployment authenticates through a mechanism like this, use the `CallerPrincipalResolver` seam below and read an identity source your mechanism populates — `HttpServletRequest.getUserPrincipal()` or the Elytron `SecurityIdentity` — instead of relying on the default Jakarta Security source.

For applications that want to supply the caller principal without relying on a CDI `@Alternative` override at all, `RatchetOptions` exposes a second, independent path:

```java
@FunctionalInterface
public interface CallerPrincipalResolver {
    Optional<String> resolve();
}
```

Configure it through the builder:

```java
RatchetOptions.builder()
    .callerPrincipalResolver(myResolver)
    .build();
```

Caller-principal resolution cascades in this order:

1. The configured `CallerPrincipalResolver`, if present.
2. The caller principal bound to the running job's `JobContext`.
3. The CDI `CallerPrincipalProvider`.
4. No principal.

`Optional.empty()`, a `null` `Optional`, or a thrown `RuntimeException` from a resolver/provider makes only that source empty; Ratchet continues to the next source instead of failing submission. This is important for worker threads: a child job submitted from inside a running job inherits the parent's captured principal from `JobContext`, and that inherited value outranks a provider that would otherwise return a worker-thread service account fallback.

Ratchet never invents a principal. A `NULL` `caller_principal` means no principal was captured, such as a background or system-initiated submission. If your application wants a literal value like `"system"`, return that value from the resolver.

If your producer builds `RatchetOptions` through `RatchetOptionsFactory.fromEnvironment(...)` instead of the builder, attach the resolver afterward with `withCallerPrincipalResolver`, since `fromEnvironment` returns a finished instance rather than a `Builder`:

```java
RatchetOptionsFactory.fromEnvironment(overlay)
    .withCallerPrincipalResolver(() ->
        currentUser.isSet() ? Optional.of(currentUser.get()) : Optional.empty());
```

### Proxy discipline

For public submission calls, the reference implementation resolves the principal once and stamps that same value on every node created by that submission: the parent job, batch children, chain steps, workflow branches, and gates. `resolve()` is also called for cancellation, pause, resume, retry, signal delivery, or read authorization checks — but the `CallerPrincipalResolver` instance itself is captured only **once**, when your `@ApplicationScoped RatchetOptions` producer method runs. If you close the lambda over a directly-injected `@Dependent` bean, you freeze whatever value was live at container startup, reproducing the exact bug this seam exists to fix.

Close over a normal-scoped CDI proxy, or inject `Instance<T>` and call `.get()` from inside `resolve()`, so every invocation re-resolves the live actor — the same pattern the built-in `PrincipalSource` implementations use:

```java
@ApplicationScoped
public class SchedulerConfiguration {

    @Inject Instance<CurrentUserContext> currentUserContext;

    @Produces
    @ApplicationScoped
    RatchetOptions ratchetOptions() {
        return RatchetOptions.builder()
            .callerPrincipalResolver(() ->
                currentUserContext.isResolvable()
                    ? Optional.ofNullable(currentUserContext.get().userId())
                    : Optional.empty())
            .build();
    }
}
```

`CurrentUserContext` here is an application-defined, narrowly-scoped bean (`@RequestScoped` or similar); `Instance<T>.get()` re-resolves it on every call instead of freezing it at startup.

A resolver may be invoked from a background or materializer thread (chain-step continuation, workflow-branch creation, batch-child creation) where a request-scoped proxy is not active. Ratchet treats a thrown `RuntimeException` — and a `null` `Optional` return — as `Optional.empty()` rather than failing the submission, but a resolver that legitimately has no caller identity available should prefer returning `Optional.empty()` directly.

`JobContext` is a plain thread-local, not an inheritable context. If job code uses `CompletableFuture.supplyAsync(...)`, a manually managed executor, or another thread handoff and submits a job there, that submission does not inherit the parent job's principal from `JobContext`. Inheriting submissions must happen on the job execution thread while Ratchet's `JobContext` bind is active.

## ClassPolicy

The default `PackagePrefixClassPolicy` has an empty allowlist. Ratchet refuses to start until you provide a real allowlist, because jobs execute application code by design.

For demos and tests only, you can opt out through options:

```java
RatchetOptions.builder()
    .security(s -> s.allowEmptyClassPolicy(true))
    .build();
```

In that mode the default policy still rejects every target class. Install a real `ClassPolicy` before running jobs.

## Security and read-surface masking

Two independent controls limit sensitive data exposure:

| Builder method | Property / environment variable | Default | Scope |
|---|---|---:|---|
| `security.redactEmails(boolean)` | `ratchet.security.redact-emails` / `RATCHET_REDACT_EMAILS` | `true` | Removes email-shaped strings from sanitized failure text before it is persisted or published |
| `security.maskPayloads(boolean)` | `ratchet.security.mask-payloads` / `RATCHET_MASK_PAYLOADS` | `false` | Masks sensitive keys in `JobDetail` parameters, trace context, and result values returned by query APIs |

Payload masking is a presentation boundary. It does not rewrite durable payloads and does not change the values handed to a worker. When masking is enabled, `PayloadMaskingPolicy` decides which field names are sensitive; provide a CDI alternative when the built-in credential and PII names do not match your domain.

## What's next

- **Batch processing** -- Build parallel batch jobs with progress tracking and streaming pipelines
- **Recurring jobs** -- Use `@Recurring` annotations and programmatic cron scheduling
- **Circuit breaker** -- Protect external service calls with `@CircuitBreakerProtected`
- **Custom stores** -- Use the TCK to validate your own persistence backend
