---
sidebar_position: 7
title: Retry Strategies
description: BackoffPolicy, RetryPolicy SPI, and how backoff delays are calculated
---

# Retry Strategies

When a job fails and is eligible for retry, Ratchet calculates a delay before rescheduling. This delay is controlled by two mechanisms: the built-in `BackoffPolicy` enum and the `RetryPolicy` SPI.

## BackoffPolicy

The `BackoffPolicy` enum defines three built-in strategies:

### NONE -- Immediate Retry

No delay between retry attempts. The job is rescheduled with `scheduled_time = now`.

```java
scheduler.enqueue(() -> quickValidation(data))
    .withMaxRetries(3)
    .withBackoff(BackoffPolicy.NONE, Duration.ZERO)
    .submit();
```

Best for failures that are unlikely to be caused by temporary conditions (e.g., retrying with slightly different parameters, or when the fix is expected to be deployed between attempts).

### FIXED -- Constant Delay

A constant delay is applied between each retry attempt, regardless of the attempt number.

```java
scheduler.enqueue(() -> externalApi.call(payload))
    .withMaxRetries(5)
    .withBackoff(BackoffPolicy.FIXED, Duration.ofSeconds(10))
    .submit();
```

| Attempt | Delay |
|---------|-------|
| 1 (initial) | immediate |
| 2 | 10 seconds |
| 3 | 10 seconds |
| 4 | 10 seconds |

Best for rate-limited services where a predictable interval between calls is desired.

### EXPONENTIAL -- Doubling Delay

The delay doubles with each attempt, starting from the configured base. This is the most commonly used strategy for transient failures.

```java
scheduler.enqueue(() -> paymentService.charge(invoice))
    .withMaxRetries(5)
    .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(1))
    .submit();
```

| Attempt | Delay | Cumulative Wait |
|---------|-------|----------------|
| 1 (initial) | immediate | 0s |
| 2 | 1 second | 1s |
| 3 | 2 seconds | 3s |
| 4 | 4 seconds | 7s |
| 5 | 8 seconds | 15s |

The formula is: `delay = baseMs * 2^(attempt - 1)`

**Overflow protection:** The exponent is capped at 20 (2^20 = ~1 million), and the total delay is capped at 24 hours. With a 1-second base:

| Attempt | Delay |
|---------|-------|
| 10 | ~8.5 minutes |
| 15 | ~4.5 hours |
| 20 | ~6 days (capped to 24h) |
| 21+ | 24 hours (cap) |

## Configuring Backoff

Backoff is configured per job at submission time:

```java
// On JobBuilder
scheduler.enqueue(() -> task())
    .withMaxRetries(3)
    .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(5))
    .submit();
```

Or through `JobOptions` for recurring jobs:

```java
scheduler.scheduleRecurring("0 0 * * * ?", ZoneId.of("UTC"), () -> task())
    .withOptions(JobOptions.defaults()
        .withMaxRetries(3)
        .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(5)))
    .submit();
```

Or via the `@Recurring` annotation:

```java
@Recurring(
    cron = "0 0 * * * ?",
    maxRetries = 5,
    backoffPolicy = BackoffPolicy.EXPONENTIAL,
    backoffDelayMs = 2000
)
public void hourlySync() { ... }
```

### Default Values

If no backoff is configured:

| Property | Default |
|----------|---------|
| `maxRetries` | 0 (no retries) |
| `backoffPolicy` | NONE |
| `backoffParam` | Duration.ZERO |

A job with `maxRetries = 0` never retries -- any failure goes directly to the DLQ.

## RetryPolicy SPI

For more sophisticated retry logic, implement the `RetryPolicy` SPI:

```java
public interface RetryPolicy {
    boolean shouldRetry(int attempt, Throwable cause);
    Duration getDelay(int attempt);
}
```

### How RetryPolicy Interacts with BackoffPolicy

The engine consults both:

1. `RetryPolicy.shouldRetry(attempt, cause)` decides **whether** to retry
2. If retrying, `RetryPolicy.getDelay(attempt)` is checked first
3. If the policy returns `Duration.ZERO`, the engine falls back to `BackoffPolicyHandler.computeDelay()` using the job's configured `BackoffPolicy`
4. If the policy returns a non-zero duration, that duration is used as the delay

This layered design means the `RetryPolicy` SPI can override both the retry decision and the delay, or defer to the per-job configuration.

For a hard execution timeout or a cooperative stop that honors a timeout request, Ratchet creates
a new `TimeoutException` with no cause. The timeout handler evaluates its injected non-retryable
predicate first. If the predicate returns `true`, it vetoes the retry even when retries remain,
and Ratchet skips `RetryPolicy.shouldRetry`. The built-in `@DoNotRetry` check cannot match the
fresh timeout exception, even if the worker threw an annotated exception. If the predicate
returns `false` and retries remain, `RetryPolicy.shouldRetry` receives the `TimeoutException` and
can decline the retry. With the default policy and `BackoffPolicy.NONE`, an eligible job can
retry immediately.

A null return from `getDelay` sends a timed-out job down the terminal timeout path. So does a
`RuntimeException` or an `Error` from either policy method, except that `VirtualMachineError`
and `ThreadDeath` propagate. For an ordinary job failure, a null delay raises a
`NullPointerException` during retry handling.

Ratchet calls the timeout policy inside the new transaction that commits the managed timeout
transition. Without a completion transaction helper, Ratchet runs the transition directly and the
store commits its writes. On a repeated transition for a tracked attempt, Ratchet reuses the
policy decision and retry time once computed. It rechecks the claim and batch parent before
rescheduling. A signal-wait timeout bypasses `RetryPolicy` and uses the job's retry limit and
configured backoff.

### Default Implementation

The default `DefaultRetryPolicy` always returns `true` for `shouldRetry()` and `Duration.ZERO` for `getDelay()`. This means it defers entirely to the job's configured `maxRetries` and `BackoffPolicy`.

### Custom RetryPolicy Example

```java
@Alternative
@Priority(APPLICATION)
@ApplicationScoped
public class SmartRetryPolicy implements RetryPolicy {

    @Override
    public boolean shouldRetry(int attempt, Throwable cause) {
        // Never retry authentication failures
        if (cause instanceof AuthenticationException) {
            return false;
        }
        // Allow up to 10 retries for network errors
        if (cause instanceof IOException) {
            return attempt <= 10;
        }
        // Default: defer to job configuration
        return true;
    }

    @Override
    public Duration getDelay(int attempt) {
        // Use custom delay for network errors
        // Return Duration.ZERO to use the job's configured backoff
        return Duration.ZERO;
    }
}
```

### When to Use RetryPolicy vs BackoffPolicy

| Scenario | Use |
|----------|-----|
| Fixed delay for all retries of a job | `BackoffPolicy.FIXED` |
| Exponential backoff | `BackoffPolicy.EXPONENTIAL` |
| Different retry behavior by exception type | Custom `RetryPolicy` |
| Global retry rules across all jobs | Custom `RetryPolicy` |
| Per-job retry configuration | `BackoffPolicy` on `JobBuilder` |

## Delay Calculation Internals

The `BackoffPolicyHandler` is a stateless utility that computes delays:

```java
static long computeDelay(BackoffPolicy policy, int baseMs, int attempts) {
    return switch (policy) {
        case NONE -> 0L;
        case FIXED -> baseMs;
        case EXPONENTIAL -> {
            int cappedExponent = Math.min(attempts - 1, MAX_EXPONENT);
            long multiplier = 1L << cappedExponent;
            long exponentialDelay =
                (multiplier > 0 && baseMs <= MAX_EXPONENTIAL_DELAY_MS / multiplier)
                    ? baseMs * multiplier
                    : MAX_EXPONENTIAL_DELAY_MS;
            yield Math.min(exponentialDelay, MAX_EXPONENTIAL_DELAY_MS);  // 24h cap
        }
    };
}
```

The `attempts` parameter is 1-based and represents the **next** attempt number. After the first failure, `attempts = 1`; after the second, `attempts = 2`, etc.

**Overflow safety:** The implementation uses bit-shifting (`1L << exponent`) rather than `Math.pow()` to avoid floating-point issues. It also guards against `long` overflow by checking bounds before multiplication.

## Retry Scheduling Flow

When a retry is decided:

1. **Delay calculation:** `RetryPolicy.getDelay()` is checked first; if zero, `BackoffPolicyHandler.computeDelay()` is used
2. **Rescheduling:** `scheduled_time = now + delay`, `status = PENDING`
3. **Event:** `JobRetryingEvent` is published with the attempt count and next scheduled time
4. **Wakeup:** If the delay is non-zero, a delayed wakeup is scheduled so the poller knows to check at the right time

When the retry was caused by the hard execution-timeout watchdog, Ratchet publishes a
`JobExecutionTimedOutEvent` immediately before the `JobRetryingEvent`. Signal-wait retries retain
their existing `JobSignalTimedOutEvent` terminal-only contract and publish the generic
`JobRetryingEvent` when they are rescheduled.

```java
int attempt = claim.attempts() + 1;
Duration delay = retryPolicy.getDelay(attempt);
long backoff = delay.isZero()
    ? BackoffPolicyHandler.computeDelay(
        job.getBackoffPolicy(), job.getBackoffParamMs(), attempt)
    : delay.toMillis();

Instant newScheduledTime = Instant.now().plusMillis(backoff);
var retry = new JobRetryStore.ClaimRetry(
    job.getId(), claim.claimSeq(), claim.attempts(), false, errorMessage, newScheduledTime);
var outcome = jobStore.retryClaim(retry);
```

## Combining with @DoNotRetry

For ordinary job failures, Ratchet checks `@DoNotRetry` **before** the `RetryPolicy` SPI. If the
exception class or the class of one of its causes carries the annotation, the job moves directly
to the DLQ regardless of retry configuration or policy.

<div class="docs-diagram docs-decision-grid" role="img" aria-label="Retry decision order: DoNotRetry first, maxRetries second, RetryPolicy third, then calculate delay and reschedule.">
  <div class="docs-decision-row">
    <div class="docs-diagram-card">
      <strong>1. `@DoNotRetry`?</strong>
      <small>Annotation wins over all retry settings.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--danger">
      <strong>Yes</strong>
      <small>DLQ immediately.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--active">
      <strong>No</strong>
      <small>Check the job budget.</small>
    </div>
  </div>
  <div class="docs-decision-row">
    <div class="docs-diagram-card">
      <strong>2. `attempt <= maxRetries`?</strong>
      <small>Per-job configuration is checked first.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--danger">
      <strong>No</strong>
      <small>Move to DLQ.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--active">
      <strong>Yes</strong>
      <small>Consult retry policy.</small>
    </div>
  </div>
  <div class="docs-decision-row">
    <div class="docs-diagram-card">
      <strong>3. `RetryPolicy.shouldRetry()`?</strong>
      <small>Custom global rules can stop the retry early.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--danger">
      <strong>No</strong>
      <small>Move to DLQ.</small>
    </div>
    <div class="docs-diagram-card docs-diagram-card--success">
      <strong>Yes</strong>
      <small>Calculate delay and reschedule.</small>
    </div>
  </div>
</div>

## Related

- [Error Handling](./error-handling.md) -- The full error handling pipeline
- [Job Lifecycle](./job-lifecycle.md) -- State transitions during retries
- [Scheduling](./scheduling.md) -- How rescheduled jobs become visible to the Poller
