---
sidebar_position: 5
title: Custom Logging
description: Custom job-scoped logging with the JobLogger SPI
---

# Custom Logging

Ratchet provides a `JobLogger` SPI for job-scoped logging. The reference implementation creates a per-execution `JBossLoggingJobLogger` through `DefaultJobLoggerFactory`, so `JobContext.logger()` writes to the runtime logging backend by default and publishes `JobLogLine` events for applications that want to persist or stream them.

## JobLogger SPI

The interface defines five log-level methods:

```java
package run.ratchet.spi;

@Incubating
public interface JobLogger {

    /** Informational messages: job progress, milestones. */
    void info(String message);

    /** Diagnostic detail useful during development. */
    void debug(String message);

    /** Potentially problematic situations that deserve attention. */
    void warn(String message);

    /** Significant failures requiring immediate attention. */
    void error(String message);

    /** Fine-grained execution path tracing. */
    void trace(String message);
}
```

Each job execution receives its own `JobLogger` instance, bound to that job's ID. This isolates log output: messages from concurrent jobs do not interleave or lose context.

## Reference pattern: JBoss Logging implementation

The default `JBossLoggingJobLogger` bridges job logs to JBoss Logging (which auto-detects the runtime backend: JBoss LogManager, SLF4J, Log4j 2, or JDK JUL) and publishes each log line as an internal `JobLogLine` event. The event is delivered to programmatic listeners and CDI observers; database persistence is not automatic unless your application observes the event and calls `JobAuditStore.appendLogs(...)` or installs an equivalent integration.

```java
public class JBossLoggingJobLogger implements JobLogger {

    private final UUID jobId;
    private final InternalEventPublisher eventPublisher;

    public JBossLoggingJobLogger(UUID jobId, InternalEventPublisher eventPublisher) {
        this.jobId = jobId;
        this.eventPublisher = eventPublisher;
    }

    @Override
    public void info(String message) {
        log.infof("[Job %s] %s", jobId, message);
        publishLogLine(LogLevel.INFO, message);
    }

    @Override
    public void debug(String message) {
        log.debugf("[Job %s] %s", jobId, message);
        publishLogLine(LogLevel.DEBUG, message);
    }

    @Override
    public void warn(String message) {
        log.warnf("[Job %s] %s", jobId, message);
        publishLogLine(LogLevel.WARN, message);
    }

    @Override
    public void error(String message) {
        log.errorf("[Job %s] %s", jobId, message);
        publishLogLine(LogLevel.ERROR, message);
    }

    @Override
    public void trace(String message) {
        log.tracef("[Job %s] %s", jobId, message);
        publishLogLine(LogLevel.TRACE, message);
    }

    private void publishLogLine(LogLevel level, String message) {
        if (eventPublisher != null) {
            Map<String, Object> mdcSnapshot = MDC.getMap() == null
                ? new HashMap<>()
                : new HashMap<>(MDC.getMap());
            eventPublisher.publish(
                new JobLogLine(jobId, Instant.now(), level, message, mdcSnapshot));
        }
    }
}
```

If you wire a logger like this, the dual routing means:

1. **Backend log output**: Log messages appear in the container's standard log output (console, log files), prefixed with `[Job <id>]`. The actual backend depends on what JBoss Logging detects at startup: JBoss LogManager on WildFly, Logback when `ch.qos.logback.classic.Logger` is on the classpath, Log4j 2 when its API is present, and JDK `java.util.logging` as the final fallback.
2. **Event publishing**: Log lines are published as `JobLogLine` events through the `InternalEventPublisher`, which delivers them to registered programmatic listeners and CDI observers. Persist them to `JobAuditStore` only if your application wants database-backed job traces.

### Level mapping

| JobLogger Method | JBoss Logging Level | Backend Mapping |
|------------------|---------------------|-----------------|
| `info()` | `INFO` | INFO across all backends |
| `debug()` | `DEBUG` | DEBUG / FINE under JUL |
| `warn()` | `WARN` | WARN / WARNING under JUL |
| `error()` | `ERROR` | ERROR / SEVERE under JUL |
| `trace()` | `TRACE` | TRACE / FINEST under JUL |

## Using JobLogger in job tasks

The default per-job logger is available through `JobContext.current()` inside the running job:

```java
scheduler.enqueue(() -> {
        JobLogger logger = JobContext.current().logger();
        logger.info("Starting order processing");

        List<Order> orders = orderRepository.findPending();
        logger.debug("Found " + orders.size() + " pending orders");

        for (Order order : orders) {
            try {
                orderService.process(order);
                logger.trace("Processed order " + order.getId());
            } catch (Exception e) {
                logger.warn("Failed to process order " + order.getId()
                    + ": " + e.getMessage());
            }
        }

        logger.info("Completed order processing");
    })
    .submit();
```

## Implementing a custom JobLogger

### SLF4J integration

Replace JUL with SLF4J for applications using Logback, Log4j2, or other SLF4J-compatible backends:

```java
import run.ratchet.spi.JobLogger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

public class Slf4jJobLogger implements JobLogger {

    private static final Logger log = LoggerFactory.getLogger("ratchet.job");

    private final UUID jobId;

    public Slf4jJobLogger(UUID jobId) {
        this.jobId = jobId;
    }

    @Override
    public void info(String message) {
        withMdc(() -> log.info(message));
    }

    @Override
    public void debug(String message) {
        withMdc(() -> log.debug(message));
    }

    @Override
    public void warn(String message) {
        withMdc(() -> log.warn(message));
    }

    @Override
    public void error(String message) {
        withMdc(() -> log.error(message));
    }

    @Override
    public void trace(String message) {
        withMdc(() -> log.trace(message));
    }

    private void withMdc(Runnable action) {
        MDC.put("jobId", String.valueOf(jobId));
        try {
            action.run();
        } finally {
            MDC.remove("jobId");
        }
    }
}
```

With a Logback pattern like:

```xml
<pattern>%d{HH:mm:ss.SSS} [%thread] %-5level %logger{36} job=%X{jobId} - %msg%n</pattern>
```

This produces structured log output:

```
14:23:45.123 [ratchet-worker-3] INFO  ratchet.job job=42 - Starting order processing
14:23:45.234 [ratchet-worker-3] DEBUG ratchet.job job=42 - Found 15 pending orders
```

### Structured JSON logger

For log aggregation systems (ELK, Datadog Logs, CloudWatch Logs) that consume JSON:

```java
import run.ratchet.spi.JobLogger;
import jakarta.json.Json;
import jakarta.json.JsonObjectBuilder;
import java.time.Instant;
import java.util.logging.Logger;

public class JsonJobLogger implements JobLogger {

    private static final Logger log = Logger.getLogger("ratchet.job.json");

    private final UUID jobId;
    private final String jobType;
    private final String nodeName;

    public JsonJobLogger(UUID jobId, String jobType, String nodeName) {
        this.jobId = jobId;
        this.jobType = jobType;
        this.nodeName = nodeName;
    }

    @Override
    public void info(String message) {
        emit("INFO", message);
    }

    @Override
    public void debug(String message) {
        emit("DEBUG", message);
    }

    @Override
    public void warn(String message) {
        emit("WARN", message);
    }

    @Override
    public void error(String message) {
        emit("ERROR", message);
    }

    @Override
    public void trace(String message) {
        emit("TRACE", message);
    }

    private void emit(String level, String message) {
        JsonObjectBuilder builder = Json.createObjectBuilder()
            .add("timestamp", Instant.now().toString())
            .add("level", level)
            .add("jobId", jobId.toString())
            .add("jobType", jobType)
            .add("node", nodeName)
            .add("message", message);

        log.info(builder.build().toString());
    }
}
```

### Database-only logger

This logger saves lines without console output. If a job is deleted before the store locks it, `appendLogs` skips its lines.

```java
import run.ratchet.spi.JobLogger;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobLogEntity.LogLevel;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public class SilentJobLogger implements JobLogger {

    private final UUID jobId;
    private final JobAuditStore auditStore;

    public SilentJobLogger(UUID jobId, JobAuditStore auditStore) {
        this.jobId = jobId;
        this.auditStore = auditStore;
    }

    @Override
    public void info(String message) {
        persist(LogLevel.INFO, message);
    }

    @Override
    public void debug(String message) {
        persist(LogLevel.DEBUG, message);
    }

    @Override
    public void warn(String message) {
        persist(LogLevel.WARN, message);
    }

    @Override
    public void error(String message) {
        persist(LogLevel.ERROR, message);
    }

    @Override
    public void trace(String message) {
        persist(LogLevel.TRACE, message);
    }

    private void persist(LogLevel level, String message) {
        if (auditStore != null) {
            auditStore.appendLogs(
                List.of(new JobLogEntity(jobId, Instant.now(), level, message)));
        }
    }
}
```

## Wiring a custom JobLogger

The `JobLogger` is not a global CDI bean. Each job execution gets its own instance from `JobLoggerFactory`. To plug in a custom logger, provide an `@Alternative @Priority(APPLICATION)` implementation of `JobLoggerFactory` that creates your logger for each `JobLoggerContext`.

### Routing backend output

Ratchet's framework code logs through JBoss Logging, which auto-detects the runtime backend:

| Runtime | Backend |
|---|---|
| WildFly 30+ | JBoss LogManager (native) |
| Quarkus | JBoss LogManager (via `quarkus-logging-jboss-logmanager`) |
| Spring Boot, Micronaut, or other Logback apps | Logback (via SLF4J detection) |
| Standalone JDK | JDK `java.util.logging` (fallback) |

No bridge or extra dependency is required for the framework's own logs. To render the MDC keys (`jobId`, `node`, `jobCreator`, `jobType`) in your output, add `%X{jobId} %X{node} %X{jobCreator} %X{jobType}` to your formatter pattern (e.g. in `standalone.xml`, `quarkus.log.console.format`, or `logback.xml`).

### MDC keys and cross-facade behavior

Ratchet writes four MDC keys via `org.jboss.logging.MDC` during job execution:

| Key | Value | Source |
|---|---|---|
| `jobId` | The UUIDv7 job ID | Always populated for every job execution |
| `node` | The cluster node identifier | Populated when a node identity is configured |
| `jobCreator` | The Jakarta Security `CallerPrincipal` captured at enqueue | Populated when a caller principal was present |
| `jobType` | The job type | Populated when a job type is present |

These names are part of the public observability surface. Adding new keys is non-breaking; renaming or removing one of these four is a breaking change.

Whether application MDC entries unify with Ratchet's depends on the backend:

- **Logback:** Application code calling `org.slf4j.MDC.put(...)` and Ratchet calling `org.jboss.logging.MDC.put(...)` write to the *same* thread-local map. Both sets of keys appear together in `%X{...}` output and JSON encoders. This is the recommended configuration for unified MDC.
- **JBoss LogManager (WildFly):** Both APIs delegate to the LogManager's MDC. Keys unify in container log patterns.
- **Log4j 2:** JBoss Logging delegates to Log4j 2's `ThreadContext`. Application code using `org.slf4j.MDC` (via `log4j-slf4j2-impl`) shares the same context map.
- **JDK `java.util.logging` fallback:** JBoss Logging stores keys in its own per-thread map; stock JUL formatters do not render them. If application code uses `org.slf4j.MDC` via the `slf4j-jdk14` binding, the two MDC maps are *separate* and do not unify. For unified MDC in non-EE deployments, place Logback on the classpath instead of relying on the JUL fallback.

To override auto-detection, set `-Dorg.jboss.logging.provider=slf4j` (or `jboss`, `log4j2`, `jdk`) on the JVM command line.

A worked example showing the SLF4J + Logback + JBoss Logging triangle is in [`examples/logging/`](https://github.com/ratchet-run/ratchet/tree/main/examples/logging) at the repository root.

## Log persistence

If your application observes `JobLogLine` events and persists them through the `JobAuditStore` SPI, you get a queryable `scheduler_job_log` table or collection:

```sql
-- Find recent error logs for a specific job
SELECT level, message, ts
FROM scheduler_job_log
WHERE job_id = '01902c4e-c4f3-7b8a-9d3e-fedcba987654'
  AND level = 'ERROR'
ORDER BY ts DESC;
```

When log persistence is wired, the `LogPurgeTimer` in the RI cleans up old log entries based on the configured retention period, preventing unbounded log table growth.

## Best practices

**Use appropriate log levels.** Reserve `error()` for actual failures that need investigation. Use `warn()` for recoverable problems. Use `info()` for significant milestones (job started, completed, key steps). Use `debug()` and `trace()` for diagnostic detail that is normally not visible.

**Keep messages concise.** If you persist log lines, they end up in the database. Avoid logging large objects, stack traces, or binary data through the `JobLogger`. For exceptions, log the message and type rather than the full stack trace.

**Include identifiers in messages.** Since each `JobLogger` is already bound to a job ID, include any additional correlation IDs (order ID, customer ID, batch item index) in the message text to aid debugging.

**Leverage the event system carefully.** If your logger publishes through `InternalEventPublisher`, that dispatch is synchronous. If your custom logger does expensive work (network calls, file I/O), consider queuing log entries and flushing asynchronously to avoid blocking job execution.

**Configure logger levels per category.** Ratchet's framework loggers use the fully-qualified class name as the logger category (e.g. `run.ratchet.ri.core.internal.JobTask`). Configure levels through your backend of choice. Examples:

WildFly (`standalone.xml`):
```xml
<logger category="run.ratchet">
    <level name="INFO"/>
</logger>
```

Logback (`logback.xml`):
```xml
<logger name="run.ratchet" level="INFO"/>
```

Quarkus (`application.properties`):
```properties
quarkus.log.category."run.ratchet".level=INFO
```
