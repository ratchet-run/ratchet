---
sidebar_position: 5
title: Custom Logging
description: Custom job-scoped logging with the JobLogger SPI
---

# Custom Logging

Ratchet provides a `JobLogger` SPI for job-scoped logging. The reference implementation creates a per-execution `JBossLoggingJobLogger` through `DefaultJobLoggerFactory`, so `JobContext.logger()` writes to the runtime logging backend by default.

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

## Default logger

The default logger sends each line to JBoss Logging with the job ID. You can also [save lines](#log-persistence) independently of the backend's log level.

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

Set `ratchet.logs.save-enabled=true` to save lines from the default job logger in `scheduler_job_log`. Saving is off by default. Set `ratchet.logs.min-level` to the lowest level to keep. In increasing order the choices are TRACE, DEBUG, INFO, WARN and ERROR. The default saves INFO, WARN and ERROR. An unknown level prevents startup.

A custom `JobLoggerFactory` handles its own storage, even if it constructs a `JBossLoggingJobLogger`. A store without `JobAuditStore` disables saving and Ratchet reports this at startup.

The writer runs every 250 ms. It saves up to ten groups of 100 lines per run and stops after a partial group. Each group has its own transaction. Lines can arrive after the job finishes and survive a job rollback.

A failed group stays at the front of the buffer. The writer retries it once per tick for up to 60 seconds after a transient store failure. After two non-transient failures, the writer tries each line separately on the third attempt. This lets it save the other lines when one line is bad. The shutdown deadline still applies.

Ratchet limits each saved message and its serialized diagnostic context to 16,384 UTF-16 code units each. It shortens long messages without splitting a surrogate pair and includes ` [truncated]` in the limit. If the context is too large, Ratchet keeps the message and replaces the context with `{"ratchet.context":"omitted: too large"}`. Ratchet replaces U+0000 with U+FFFD in messages, context keys and values.

Each node holds up to 4,096 lines and 4,194,304 characters of message and serialized context combined. A full buffer drops new lines. A crash can lose the last lines. Shutdown accepts lines while workers drain and uses the remaining shutdown time to save them. Each node warns in the server log at most once a minute. Check `ratchet.logs.lost` for the full count.

Messages and diagnostic context can contain sensitive data. When `maskPayloads` is on, `getJobLogs` masks sensitive fields in the diagnostic context (MDC), including nested fields. Messages are free text and are never masked. Avoid secrets even when encryption is on. For globally encrypted jobs and jobs that opt in individually, Ratchet encrypts each field separately at rest and binds it to the job ID and log ID. Check both key IDs before retiring a key. The buffer, backend output and authorized query results can contain plaintext.

Call `JobQueryService.getJobLogs(jobId, limit, offset)` to read lines in timestamp and log ID order. A denied read or missing audit store returns an empty page. Follow `hasMore()` to read subsequent pages.

The purge schedule uses `ratchet.logs.retention-days` (30 by default). Archiving or deleting a job removes its lines. Keeping logs longer than jobs has no effect.

## Best practices

**Use appropriate log levels.** Reserve `error()` for actual failures that need investigation. Use `warn()` for recoverable problems. Use `info()` for significant milestones (job started, completed, key steps). Use `debug()` and `trace()` for diagnostic detail that is normally not visible.

**Keep messages concise.** If you persist log lines, they end up in the database. Avoid logging large objects, stack traces, or binary data through the `JobLogger`. For exceptions, log the message and type rather than the full stack trace.

**Include identifiers in messages.** Since each `JobLogger` is already bound to a job ID, include any additional correlation IDs (order ID, customer ID, batch item index) in the message text to aid debugging.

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
