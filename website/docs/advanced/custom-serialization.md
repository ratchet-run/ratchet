---
sidebar_position: 4
title: Payload and Result Customization
description: Customizing callback payload resolution and job result persistence
---

# Payload and Result Customization

Ratchet persists job work as a target class, method name, JVM method descriptor, static/instance flag, and argument list. The reference implementation derives that invocation from serializable callbacks by reading their bytecode.

Use `JobInvocationResolver` when you need to customize how submitted callbacks become persisted job invocations:

```java
@Alternative
@Priority(APPLICATION)
@ApplicationScoped
public class AppInvocationResolver implements JobInvocationResolver {
    @Override
    public JobInvocation resolve(Serializable callback) {
        return resolve(callback, List.of());
    }

    @Override
    public JobInvocation resolve(Serializable callback, List<Object> runtimeArguments) {
        // Return a stable invocation that can be persisted and executed later.
        return new JobInvocation(
            "com.example.jobs.InvoiceJobs",
            "run",
            "(Ljava/lang/String;)V",
            false,
            runtimeArguments);
    }
}
```

The resolver must be deterministic. A queued job may execute on another node or after a redeploy, so the target class and method descriptor must still exist when the job runs.

## Result Persistence

Job return values are separate from the invocation payload. The default `ResultPersistenceStrategy` stores JSON metadata in the job row. When a result exceeds the configured limit, Ratchet replaces the value with encrypted-or-plaintext marker metadata and stores a reserved truncation state in `result_type`. Value-based workflow conditions then fail closed instead of deserializing that metadata as the application's result class.

Override it to change result serialization, redact values, or disable result persistence:

```java
@Alternative
@Priority(APPLICATION)
@ApplicationScoped
public class RedactingResultPersistence implements ResultPersistenceStrategy {
    @Override
    public SerializedJobResult serialize(UUID jobId, Object result) {
        if (result == null) {
            return SerializedJobResult.empty();
        }
        return new SerializedJobResult("{\"stored\":true}", result.getClass().getName());
    }
}
```

The default size cap is controlled by `RatchetOptions.builder().payload(p -> p.maxResultBytes(...))`. Set it to `0` to disable truncation. If your `RatchetOptions` producer uses `RatchetOptionsFactory.fromEnvironment()`, the same cap is read from `ratchet.jobs.max-result-bytes` / `RATCHET_JOB_RESULT_MAX_BYTES`.

Custom strategies can keep returning `new SerializedJobResult(json, type)` for ordinary values. If a strategy replaces a value with truncation metadata, return `SerializedJobResult.truncated(markerJson)` so readers can identify the state without inspecting user JSON. A user result that contains a field such as `_truncated: true` remains ordinary data unless the strategy also returns Ratchet's reserved truncation type.

Ratchet calls the strategy after the job body has returned. If the strategy needs a store that can be away, throw `RatchetTransientStoreException` when the store fails. Ratchet then calls the strategy again, without running the body again, until it answers, the claim of the job is gone or the node stops. The hard timeout covers only the job body, so it does not stop these calls. If the timeout ends the attempt before Ratchet starts to save the result, the timeout decides the outcome and Ratchet does not repeat the call.

Ratchet also repeats the call when the [encryption key service](./payload-encryption.md) is away, or when the job was encrypted by a newer version of Ratchet that this node cannot read. Any other exception, or a `null` return value, which breaks the contract, fails the attempt and counts as a job failure.

In a [`@TransactionalJob`](../concepts/transactional-jobs.md) the strategy runs inside the transaction, so every exception rolls the transaction back and the body can run again. A `RatchetTransientStoreException` follows the [rules for a transient store failure](../concepts/transactional-jobs.md#rollbacks-and-retries). Any other exception counts as a job failure.

## Related SPIs

`LambdaAnalyzer` is the bytecode-inspection SPI used to reduce submitted lambdas to a stored Class/Method/Args payload. It is not the primary scheduler extension point for submitted job payloads. New integrations should use `JobInvocationResolver` and `ResultPersistenceStrategy`.
