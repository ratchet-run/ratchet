---
sidebar_position: 10
title: Annotations Reference
description: Declarative configuration annotations for recurring jobs, circuit breakers, retry control, and API stability.
---

# Annotations Reference

Declarative configuration for Ratchet jobs. These annotations provide a zero-code-configuration approach to scheduling, resilience, and retry behavior.

## @Recurring

Marks a method for cron-scheduled recurring execution. Annotated methods are automatically discovered at application startup and registered with the job scheduler.

**Package:** `run.ratchet.api`
**Target:** Method
**Retention:** Runtime

```java
@Recurring(
    cron = "0 0 2 * * ?",
    zone = "America/New_York",
    id = "nightly-cleanup",
    name = "Nightly Cleanup",
    enabled = true,
    priority = 5,
    maxRetries = 3,
    backoffPolicy = BackoffPolicy.EXPONENTIAL,
    backoffDelayMs = 1000,
    misfirePolicy = RecurringMisfirePolicy.Action.CATCH_UP,
    maxCatchUpExecutions = 11,
    overlapPolicy = RecurringOverlapPolicy.ALLOW,
    timeoutSeconds = 3600,
    tags = {"maintenance", "nightly"}
)
```

### Attributes

| Attribute | Type | Default | Required | Description |
|---|---|---|---|---|
| `cron` | `String` | -- | **Yes** | Quartz cron expression (6-7 fields) |
| `zone` | `String` | `"UTC"` | No | Timezone for cron evaluation. Must be a valid `ZoneId`. |
| `id` | `String` | `""` | No | Business key unique within the application. Defaults to the fully qualified class name and method name. Give overloads distinct explicit ids. After trimming, it must contain at most 255 printable ASCII characters. This is not the persisted UUIDv7 job ID. |
| `name` | `String` | `""` | No | Human-readable name for logs and monitoring. Defaults to method name. |
| `enabled` | `boolean` | `true` | No | Whether the job is registered at startup. |
| `priority` | `int` | `5` | No | Priority on a 1-10 scale. Mapped to `JobPriority` (see [mapping](./job-options#priority-in-recurring)). |
| `maxRetries` | `int` | `3` | No | Maximum retry attempts on failure. |
| `backoffPolicy` | `BackoffPolicy` | `EXPONENTIAL` | No | Retry delay strategy: `NONE`, `FIXED`, or `EXPONENTIAL`. |
| `backoffDelayMs` | `long` | `1000` | No | Base delay in milliseconds for backoff calculations. |
| `misfirePolicy` | `RecurringMisfirePolicy.Action` | `CATCH_UP` | No | Backlog action: `SKIP`, `FIRE_ONCE`, or bounded `CATCH_UP`. A backlog means at least two cron occurrences are overdue. |
| `maxCatchUpExecutions` | `int` | `11` | No | Maximum total overdue occurrences created by `CATCH_UP`. It is ignored and has no effect for `SKIP` or `FIRE_ONCE`. |
| `overlapPolicy` | `RecurringOverlapPolicy` | `ALLOW` | No | What happens when the method is due while an earlier run of it is still active. `ALLOW` starts another run. `SKIP` starts none. See [Overlapping runs](../concepts/scheduling.md#overlapping-runs). |
| `timeoutSeconds` | `long` | `3600` | No | Maximum execution time in seconds (default: 1 hour). |
| `resource` | `String` | `""` | No | Resource that each run needs a permit for. Runs of a schedule can overlap by default, and a resource with a limit of 1 stops that. Set the limit before Ratchet registers the method. The name follows the same rule as [`withResource`](./job-builder#withresource). See [Overlapping runs](../concepts/scheduling.md#overlapping-runs). |
| `tags` | `String[]` | `{}` | No | Tags for filtering and categorization. |

### Cron expression format

Uses Quartz cron format with 6-7 fields:

```
second minute hour day-of-month month day-of-week [year]
```

| Expression | Schedule |
|---|---|
| `0 0 2 * * ?` | Every day at 2:00 AM |
| `0 */15 * * * ?` | Every 15 minutes |
| `0 0 9 ? * MON` | Every Monday at 9:00 AM |
| `0 0 0 1 * ?` | First day of every month at midnight |
| `0 30 8 ? * MON-FRI` | Weekdays at 8:30 AM |

### Method requirements

- Must be `public`
- Must have **no parameters** or a single [`JobContext`](./job-context) parameter
- Must be in a managed bean (e.g., `@ApplicationScoped`)
- Return type is ignored

### Recurring ids and annotation placement

Each enabled method needs a unique id in the application. Give overloaded methods distinct explicit ids. If two enabled methods share an id, startup fails and the error names both methods. Methods with `enabled = false` do not count.

The default id starts with the bean class, so a method inherited from a superclass gets the name of the subclass. If a bean replaces its superclass bean, for example with `@Primary` or `@Alternative`, Ratchet registers only the methods of the replacement.

You can put `@Recurring` on a method in the bean class, a superclass or an interface. The nearest class annotation wins over any interface annotation. A child interface takes precedence over its parent. If two unrelated interfaces give the same method different values, startup fails unless you put `@Recurring` on the class method.

These rules apply on Jakarta EE, Quarkus, Spring Boot and Micronaut.

### Examples

```java
@ApplicationScoped
public class MaintenanceService {

    // Simple recurring job -- runs at 2 AM daily
    @Recurring(cron = "0 0 2 * * ?", name = "Nightly Cleanup")
    public void performCleanup() {
        // cleanup logic
    }

    // With JobContext for logging and parameters
    @Recurring(
        cron = "0 */30 * * * ?",
        zone = "America/New_York",
        name = "Data Sync"
    )
    public void syncData(JobContext ctx) {
        ctx.logger().info("Starting sync for job " + ctx.jobId());
        // sync logic
    }

    // High-priority with custom retry policy
    @Recurring(
        cron = "0 0 * * * ?",
        name = "Hourly Health Check",
        priority = 9,
        maxRetries = 5,
        backoffPolicy = BackoffPolicy.EXPONENTIAL,
        backoffDelayMs = 2000,
        tags = {"health", "monitoring"}
    )
    public void healthCheck() {
        // health check logic
    }

    // Discard an outage backlog and resume at the next future cron time
    @Recurring(
        cron = "0 * * * * ?",
        misfirePolicy = RecurringMisfirePolicy.Action.SKIP
    )
    public void refreshCache() {
        // a single late occurrence still runs normally
    }

    // Explicitly disabled
    @Recurring(
        cron = "0 0 3 * * ?",
        name = "Archive Old Records",
        enabled = false
    )
    public void archiveRecords() {
        // archiving logic
    }
}
```

### Lifecycle

1. At application startup, Ratchet scans managed beans for `@Recurring` methods.
2. Ratchet registers each enabled method using its `id` as the business key. If a method is not valid, for example because its cron expression cannot be parsed, Ratchet logs the error, skips the method and keeps any schedule already stored under that id. If the method is valid but its schedule cannot be stored, for example because its resource has no limit, Spring Boot and Micronaut applications do not start. Jakarta EE servers and Quarkus start, log the error and keep trying. A schedule already stored under that id keeps its settings, and this node does not fire it until an attempt succeeds.
3. The scheduler creates individual job instances at each scheduled execution time, applying the persisted misfire policy when at least two occurrences are overdue.
4. If a job with the same business key is already active (PENDING/RUNNING), it is replaced.

## @CircuitBreakerProtected

Wraps method invocations through the configured [`ResilienceStrategy`](./spi-interfaces#resiliencestrategy) for circuit breaker protection. When the circuit opens, calls fail fast with `CircuitBreakerOpenException`.

**Package:** `run.ratchet.api`
**Target:** Type, Method
**Retention:** Runtime
**Meta-annotations:** `@InterceptorBinding`, `@Inherited`

:::info
This annotation is marked `@Incubating` and may change in future versions.
:::

```java
@CircuitBreakerProtected(
    service = "payment-gateway",
    profile = CircuitBreakerProfile.EXTERNAL_API
)
```

### Attributes

| Attribute | Type | Default | Required | Description |
|---|---|---|---|---|
| `service` | `String` | `""` | No | Service name for grouping circuit breakers; when blank, the breaker key is derived from the method name. Used in logging and monitoring. |
| `profile` | `CircuitBreakerProfile` | `DEFAULT` | No | Pre-configured circuit breaker profile. |
| `recordExceptions` | `Class<? extends Throwable>[]` | `{}` | No | Failure classes matched through the cause chain, including subclasses. |
| `ignoreExceptions` | `Class<? extends Throwable>[]` | `{}` | No | Classes excluded from success and failure accounting; ignore matches win. |

Exception lists are unioned with profile configuration. With no record classes or predicate, all exceptions not ignored count as failures. Otherwise non-matching exceptions count as neither success nor failure. All exceptions are rethrown unchanged. Predicates and configuration-level exception lists require a `CircuitBreakerConfigProvider`; annotations cannot hold predicates. See [Choosing Which Exceptions Count](../advanced/circuit-breakers#choosing-which-exceptions-count).

### CircuitBreakerProfile

Pre-configured profiles for common use cases:

| Profile | Use Case | Failure Threshold | Sliding Window | Wait Duration |
|---|---|---|---|---|
| `DEFAULT` | General internal services | 50% | 100 calls | 30 seconds |
| `FAST` | Quick failure detection | 50% | 20 calls | 10 seconds |
| `CRITICAL` | High-availability services | 75% | 200 calls | 60 seconds |
| `EXTERNAL_API` | Third-party integrations | 60% | 50 calls | 60 seconds |
| `CLAIM_PATH` | Poller store-claim path | 50% | 20 calls | 5 seconds |

### Examples

```java
@ApplicationScoped
public class PaymentGateway {

    // Method-level circuit breaker
    @CircuitBreakerProtected(
        service = "stripe-api",
        profile = CircuitBreakerProfile.EXTERNAL_API
    )
    public PaymentResult charge(PaymentRequest req) {
        return stripeClient.charge(req);
    }
}

// Class-level circuit breaker (applies to all methods)
@CircuitBreakerProtected(service = "inventory-service")
@ApplicationScoped
public class InventoryClient {
    public int checkStock(String sku) { /* ... */ }
    public void reserveStock(String sku, int qty) { /* ... */ }
}
```

When the circuit breaker opens, calls throw `CircuitBreakerOpenException` immediately without invoking the protected method.

## @DoNotRetry

Marks an **exception class** as permanently non-retryable. When a job fails with an exception annotated with `@DoNotRetry`, the scheduler skips retry attempts and moves the job directly to the dead letter queue.

**Package:** `run.ratchet.api`
**Target:** Type (applied to exception classes)
**Retention:** Runtime

```java
@DoNotRetry("Validation errors should not be retried")
public class ValidationException extends Exception {
    // Exception marked as non-retryable
}
```

### Attributes

| Attribute | Type | Default | Description |
|---|---|---|---|
| `value` | `String` | `""` | Optional human-readable reason why retries should be skipped |

### Example

```java
// Define a non-retryable exception
@DoNotRetry("Business validation failures are permanent")
public class ValidationException extends RuntimeException {
    public ValidationException(String message) {
        super(message);
    }
}

// When this exception is thrown, the job goes straight to DLQ
@ApplicationScoped
public class OrderProcessor {
    public void processOrder(long orderId) {
        Order order = orderRepository.find(orderId);
        if (order.total().compareTo(BigDecimal.ZERO) < 0) {
            throw new ValidationException("Order total cannot be negative");
        }
        // process...
    }
}
```

Use `@DoNotRetry` for exceptions that represent permanent failures:
- Business rule violations
- Data validation errors
- Authorization failures
- Malformed input

Do **not** use it for transient failures that might succeed on retry (network timeouts, database lock contention, etc.).

## @Incubating

Marks APIs that are experimental and may change in future versions without following the normal deprecation cycle.

**Package:** `run.ratchet.api`
**Target:** Type, Method, Field, Package
**Retention:** Runtime

```java
@Incubating
public interface ResilienceStrategy {
    // This SPI may change in a future version
}
```

`@Incubating` is applied to SPI interfaces and classes that are subject to change. If you implement an `@Incubating` interface, be aware that method signatures may be added, changed, or removed in minor releases.

Currently `@Incubating` SPIs include the scheduler extension contracts in `run.ratchet.spi`, including `RatchetConfigSource`, `JobInvocationResolver`, `ResultPersistenceStrategy`, `ExecutionTuningProvider`, `PollingStrategyProvider`, `JobLoggerFactory`, `ResilienceStrategy`, `ClassPolicy`, `ErrorSanitizer`, `ExecutorProvider`, `BeanResolver`, `MetricsCollector`, `JobLogger`, `ClusterCoordinator`, `StartupCoordinator`, and `NodeIdentityProvider`.

## See also

- [Job Options and Enums](./job-options)
- [SPI Interfaces](./spi-interfaces)
- [JobContext Reference](./job-context)
