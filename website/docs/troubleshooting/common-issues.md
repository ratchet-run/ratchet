---
sidebar_position: 2
title: Common Issues
description: Solutions for frequently encountered problems with Ratchet job scheduling, serialization, security, and database errors.
---

# Common Issues

This page covers the most frequently encountered issues when running Ratchet, along with their root causes and solutions.

## Jobs not executing

**Symptom:** Jobs are submitted successfully (you get a `JobHandle` back) but never run.

### Check 1: Is the poller running?

The poller is the heartbeat of Ratchet. If it is not running, no jobs will be claimed for execution.

Look for this log message at startup:

```
Poller initialized (batch=50)
```

If you do not see it, the `RatchetLifecycle` CDI bean may not be initializing. Ensure your `beans.xml` has `bean-discovery-mode="all"` or that Ratchet's packages are included in scanning:

```xml
<!-- META-INF/beans.xml -->
<beans xmlns="https://jakarta.ee/xml/ns/jakartaee"
       version="4.0"
       bean-discovery-mode="all">
</beans>
```

### Check 2: Are jobs stuck in PENDING?

```sql
-- Live queue state lives on scheduler_job_queue (the row is deleted at the terminal
-- transition); PENDING is a live status, so query the queue, not cold scheduler_job.
SELECT job_id, status, scheduled_time, job_type, attempts, last_error
FROM scheduler_job_queue
WHERE status = 'PENDING'
  AND scheduled_time <= NOW()
ORDER BY scheduled_time ASC
LIMIT 20;
```

If you see rows with `scheduled_time` in the past, the poller is either not running, or the thread pool is at capacity. Check thread pool utilization by looking for the `ThreadPoolManager` log messages.

### Check 3: Did startup fail because of ClassPolicy?

The most common cause of a broken fresh deployment is an empty `ClassPolicy` allowlist. Ratchet ships with that empty by design and refuses to start until you provide an override. Look for this log message:

```
ERROR: ClassPolicy allowedPackages is empty — refusing to start. Provide an
@Alternative @Priority(APPLICATION) ClassPolicy bean with your application's package
prefixes, or set RatchetOptions.security(...allowEmptyClassPolicy(true)) ONLY for
demos/tests.
```

You must provide a `ClassPolicy` bean that allows your application packages:

```java
@Alternative
@Priority(APPLICATION)
@ApplicationScoped
public class AppClassPolicy implements ClassPolicy {
    private static final Set<String> ALLOWED = Set.of(
        "com.mycompany.myapp."
    );

    @Override
    public boolean isAllowed(String className) {
        return ALLOWED.stream().anyMatch(className::startsWith);
    }
}
```

If you explicitly set `RatchetOptions.security().allowEmptyClassPolicy(true)`, the application will start but the default policy still rejects every job target. In that opt-out mode, "jobs never run" is expected until you install a real `ClassPolicy`.

### Check 4: Has Ratchet started?

On GlassFish and Payara, Ratchet may log this line during CDI startup:

```
Ratchet will start when the web module starts or when the application calls RatchetLifecycle.start().
```

This is normal in a WAR: the engine starts a moment later, when the web module starts. If this error follows about 30 seconds later, nothing started it:

```
Ratchet has not started because the persistence context was not available during CDI startup and no web module started it.
```

This happens in an EAR on Open Liberty and in an EAR without a web module. Call `RatchetLifecycle.start()` as [Starting Ratchet in an EAR](/getting-started/configuration#starting-ratchet-in-an-ear) shows.

A submit or signal delivery before the engine has started fails with `Ratchet has not started yet` when the server cannot inject the persistence context at that point. Make the call from code in a web module, or call `RatchetLifecycle.start()` first.

If startup fails with `The provider ... returned no EntityManager`, the entity-manager provider was created outside a Jakarta EE component. On GlassFish 8 this happens in an EAR without a web module.

### Check 5: Is the database accessible?

Verify the datasource is working by checking for connection errors in your server logs. A misconfigured JTA datasource will cause the poller's `claimNextBatchOptimized` call to fail silently.

## Serialization errors

**Symptom:** `ClassNotFoundException`, `NoSuchMethodException`, or `IllegalStateException` when jobs try to execute.

### Job task must be a single method invocation

Ratchet uses bytecode analysis to turn the task you submit into a stored payload. The task must
contain **exactly one method invocation** — a method reference, or a lambda whose body is a single
method call. A lambda with more than one call fails at submission with `IllegalArgumentException`:

```java
// This works - method reference
scheduler.enqueue(myService::processData);

// This works - lambda wrapping one call
scheduler.enqueue(() -> myService.processData());

// This works - the captured argument is stored with the job
String name = "test";
scheduler.enqueue(() -> myService.processData(name));

// This works - int arithmetic is computed once, when you submit the job
int attempt = 1;
scheduler.enqueue(() -> myService.retry(attempt + 1));

// This fails - more than one invocation
scheduler.enqueue(() -> {
  myService.prepare();
  myService.processData(name);
});
```

For complex logic, put it in a method on a CDI bean and submit that method instead.

`Lambda analysis does not support opcode ...` means that the lambda computes something Ratchet cannot
evaluate, such as `long` arithmetic, string concatenation or a comparison. Compute the value before
the lambda and capture it in a local variable.

Captured arguments are persisted as JSON, not JDK-serialized, so they must be JSON-representable —
strings, numbers, and booleans round-trip as themselves, and your own types are serialized and
rebuilt by the payload serializer. Implementing `java.io.Serializable` is neither required nor
sufficient.

If submission fails while analyzing or serializing a lambda, check the exception cause:

- The target class must be accessible from the thread context classloader and its method must be
  `public`.
- Captured arguments must be JSON-representable.
- In a native image, the class containing the lambda needs serialization metadata and, for inline
  lambdas, its class resource. See [Quarkus native builds](../deployment/quarkus.md#native-image).

### Argument refused at submission

```
IllegalArgumentException: Argument 1 of com.myapp.Drawings.draw (com.myapp.Shape) cannot be read
back from storage (jakarta.json.bind.JsonbException). Declare a concrete class that the
PayloadSerializer can restore, or pass simple values such as an id.
```

A worker does not receive your object. It receives a copy that the payload serializer builds from
the stored JSON and the parameter type that the method declares. Ratchet makes this copy once during
submission and refuses the job if the copy fails or has the wrong type.

| What you submit | What a worker would get | What to do |
|-----------------|-------------------------|------------|
| A value for an interface or abstract parameter, or a class that the serializer cannot create | An error | Declare a concrete class that the serializer can restore, or pass an id |
| `List<Shape>` where `Shape` is an interface, or `List<? extends Order>` | A list of maps | Declare the concrete element type, such as `List<Order>` |
| A `UUID`, enum or date for `<T> void handle(T value)` | A `String` | Declare the type of the parameter |
| A type that the [`ClassPolicy`](#classpolicy-rejecting-deserialization) does not allow | A `SecurityException`, which submission now throws too | Allow the type |
| `() -> new Mailer("example.com").send()` | No `Mailer`, because a job does not store [the object its method is called on](../api-reference/functional-interfaces.md#instance-methods-run-on-a-bean) | Inject a bean and call the method on it, or pass the data as arguments |

You can pass a subclass where the method declares its superclass, but the copy has the declared type.
With the default serializer, a `Dog` passed to `feed(Animal animal)` arrives as an `Animal` without
the fields that only `Dog` has. Declare `Dog` if the job needs them.

Because of this check, the constructors, setters, JSON-B adapters and deserializers of your argument
types also run during submission, on the submitting thread and in its transaction. Keep them free of
side effects.

The check uses the serializer and the class policy of the application that submits the job. If your
workers run in another application, give both the same configuration. Ratchet does not check the
arguments of the task itself when a
[`PreExecutionArgResolver`](../api-reference/spi-interfaces.md#preexecutionargresolver) is
registered, because the resolver can replace them.

The check does not find every wrong type. Strings, booleans and most numbers are not checked, so an
`Integer` for a type variable that your class sets to `Integer` still arrives as a `BigDecimal`. The
elements of a `List<T>` with an open type variable and of generic arrays such as `List<Order>[]` are
not checked either. Declare concrete types where the exact type matters.

### Record fails to deserialize on JDK 17

**Symptom:** a job argument or job result that is a Java record fails to deserialize with
`ClassCastException`, for example `BigDecimal cannot be cast to class Integer`, on JDK 17 or on a
JDK 21 update before 21.0.6. The same job works on newer runtimes.

This happens when the record declares a compact canonical constructor and has a generic component
such as `List<Integer>`, was compiled with javac 21 or later (even with `--release 17`), and runs on
one of those older runtimes with Yasson. javac 21 marks the compact constructor's parameters as
mandated, and those runtimes then report their raw types through reflection
([JDK-8320575](https://bugs.openjdk.org/browse/JDK-8320575)), so JSON-B reads the list elements as
`BigDecimal`.

To fix it, replace the compact constructor with an explicit canonical constructor, compile the
record on JDK 17, or run on JDK 21.0.6 or later. The explicit constructor needs no extra
annotations.

### Job class or method not found on this node

**Symptom:** A job goes back to `PENDING` every 30 to 40 seconds and its attempt count does not change.
The node that claimed it logs a warning with one of these reasons:

```
Class com.myapp.jobs.NewService cannot be loaded: com.myapp.jobs.NewService
Method processData with descriptor (Ljava/lang/String;)V not found in class com.myapp.jobs.NewService
```

This happens when:
- A rolling deployment is in progress and an old node claimed a job that only the new version has
- The class or method was renamed or removed, or the method's parameters or return type changed, after the job was submitted
- The class is in a module or WAR that Ratchet's class loader cannot see

Ratchet gives the job back so that a node with the code can run it. It stops doing that after one hour, or
after the time you set with
[`ratchet.execution.missing-target-grace-seconds`](../deployment/configuration-reference.md#missing-job-code).
With `0` it does not wait at all.
The job then fails with the same reason and goes to the dead-letter queue. The warning appears at most once every ten
minutes for the same class or method on each node.

The same happens when the missing class or method belongs to a callback or to a workflow condition of the job. Those
two do not fail the job after the limit; see [Deploy new job classes](../deployment/rolling-upgrades.md#deploy-new-job-classes).

**Solution:** During a deployment, wait for the new nodes or see
[Deploy new job classes](../deployment/rolling-upgrades.md#deploy-new-job-classes). If the class was
renamed or removed, deploy a version that has it and retry the job with `retryJob`, or cancel the job.

### Stored data of a job cannot be read

**Symptom:** A job goes back to `PENDING` every 30 to 40 seconds and its attempt count does not change.
Its last error starts like this:

```
java.lang.IllegalStateException: The stored data of this job cannot be read -> caused by ...
```

The node claimed the job but could not turn its stored row back into a job. This happens when:
- The stored payload or parameters were changed by hand or are damaged
- A custom `PayloadSerializer` cannot read rows that an earlier version of it wrote
- An older version of the application or of Ratchet runs again and does not know a stored value

Another node may be able to read the job, so Ratchet gives it back. It stops after one hour, or after the
time you set with
[`ratchet.execution.missing-target-grace-seconds`](../deployment/configuration-reference.md#missing-job-code).
The job is then `FAILED` with the same error and goes to the dead-letter queue. Its `onFailure` callback
does not run, because it is part of the data that cannot be read. The node logs an error with a stack trace
the first time and again when the job ends.

**Solution:** Cancel the job with `cancelJob(id)` and submit it again. If you can repair the cause, for
example with a serializer that reads the old rows, the job runs at its next claim. A job that already failed
runs again after `retryJob(id)`.

`cancelJob`, `pauseJob`, `resumeJob`, `retryJob` and `deliverSignal` work for such a job. `replace` throws an
`IllegalStateException`, because it has to save the whole job. So does `resumeJob` if a newer version paused
the job from a status that this node does not know. Job lists and job details show the job with
[`dataUnreadable`](../api-reference/job-query-service.md#jobs-whose-stored-data-cannot-be-read) set to
`true`, so you can find it.

A follow-up that cannot be read does not hold up the job before it. That job can be canceled, and it stores
the end of its run as usual. A follow-up that waits for the job's success is canceled when the job fails or
is canceled. A follow-up that the job's end makes due, such as the next step after a success or a `thenOnFailure` branch
after a failure, becomes due as usual, without the earlier job's result. After a success, Ratchet also logs
an error, because it could not pass the result. A batch that succeeds without a combined result does not
read its follow-ups, so it logs nothing for them. The follow-up does not go to the dead-letter queue at this
point. If the node that picks it up still cannot read it,
it is handled as described above, or fails at once if its encryption key was removed. When a follow-up that
takes the result can be read again, it fails without running, because the result is missing. A follow-up
that does not take the result runs as usual. See [Passing a result](../concepts/workflows.md#passing-a-result). Two cases make the success write wait
instead. If a newer Ratchet version wrote the follow-up, the write waits for an upgraded node. If the key
service does not answer while Ratchet reads the follow-up, the write waits until it answers. Both cases
apply only when none of the follow-up's encrypted values (its payload, callbacks and parameters) has a
removed key or another permanent decryption failure. If one has, the follow-up cannot be read, as described
above. Neither case applies to a batch that succeeds without a combined result. See
[When the success write has to wait](../concepts/execution-model.md#when-the-success-write-has-to-wait).

When the node loads the job, a missing key or a value that cannot be decrypted has no such wait: the job
fails at its first claim. A value in a newer encryption format, or one that needs the key service while it
is away, is given back with no time limit. See
[Failure behavior](../advanced/payload-encryption.md#failure-behavior).

A node can stop while it submits a job with follow-ups. Another node then cancels the unfinished
submission, but it skips a job whose stored data cannot be read and logs a warning with the number of
skipped jobs. Cancel such a job by its ID.

### Workflow branches canceled because a condition cannot be loaded

**Symptom:** A job or batch finished, but none of its conditional branches ran. The log has an error, and the canceled
branches have the same text as their last error:

```
Cannot decide which workflow branch of job <id> runs: the condition of branch <id> cannot be loaded: Class com.myapp.NewRules cannot be loaded: com.myapp.NewRules
```

The job waited for a node with the class until the limit passed, or the class exists but a class that it needs is
missing. In the second case the text ends with the type of the error, and a warning in the log has the stack
trace. Ratchet released no branch, because it could not know which one was right.

**Solution:** Deploy a version that has the class and submit the work of the branch as a new job. `retryJob` does not
bring the canceled branches back.

### Method is not public

```
SecurityException: Only public methods can be scheduled as jobs.
```

The target method is `private`, `protected` or package-private. The job fails at once, on every node.

**Solution:** Make the method `public` and retry the job.

## ClassPolicy rejecting deserialization

**Symptom:** Jobs fail immediately with a `SecurityException` mentioning "not allowed for job execution."

```
SecurityException: Class com.myapp.service.PaymentService is not allowed for job execution.
```

The `PackagePrefixClassPolicy` checks if the target class name starts with any of the configured package prefixes. The default set is **empty**, meaning all classes are rejected.

**Diagnosis:**

```sql
-- Find which classes are being rejected. A FAILED job is terminal: its hot queue row
-- has been deleted and last_error was copied to terminal_error on the cold scheduler_job
-- row, so filter on terminal_status / terminal_error here.
SELECT DISTINCT payload::jsonb ->> 'target' as target_class, terminal_error
FROM scheduler_job
WHERE terminal_status = 'FAILED'
  AND terminal_error LIKE '%not allowed%'
ORDER BY target_class;
```

**Solution:** Register a `ClassPolicy` bean that includes your application packages. See the example in the "Jobs Not Executing" section above.

:::caution
Do not add broad prefixes like `java.` or `javax.` to your allowed packages. The ClassPolicy exists to prevent remote code execution attacks where an attacker could invoke `Runtime.getRuntime().exec()` through a crafted job payload.
:::

## Duplicate recurring jobs

**Symptom:** The same recurring job runs multiple times per scheduled interval.

Recurring jobs use a **business key** for active-uniqueness. The database enforces this through a dedicated reservation table whose primary key is the business key, so only one active owner can hold a given key at a time:

```sql
-- Active business-key uniqueness lives in scheduler_business_key_reservation,
-- not in an index on scheduler_job. The primary key serializes ownership.
CREATE TABLE scheduler_business_key_reservation (
    business_key TEXT        NOT NULL,
    owner_job_id uuid        NOT NULL,
    owner_table  TEXT        NOT NULL,
    reserved_at  TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_scheduler_business_key_reservation PRIMARY KEY (business_key)
);
```

The `scheduler_job.business_key` column remains for observability and archive/search projections; it is not the uniqueness mechanism. Cancel paths delete the reservation row to release the key.

Duplicates happen when:

1. **Idempotency key collision** -- two different jobs accidentally share the same idempotency key (each job gets a unique UUID by default, so this is rare)
2. **Business key not set** -- if you are creating recurring jobs programmatically without a business key, the uniqueness constraint does not apply
3. **Redeployment timing** -- the old recurring instance completes (moves to SUCCEEDED) just as the new deployment creates a fresh one

**Diagnosis:**

```sql
-- Check for duplicate active recurring jobs. Live status lives on scheduler_job_queue
-- (job_type and business_key are denormalized there for the claim path).
SELECT business_key, COUNT(*) as active_count
FROM scheduler_job_queue
WHERE job_type = 'RECURRING'
  AND status IN ('PENDING', 'RUNNING', 'PAUSED')
  AND business_key IS NOT NULL
GROUP BY business_key
HAVING COUNT(*) > 1;
```

**Solution:** Schedules from `@Recurring` methods always have a business key, so they need no change. If you are scheduling recurring jobs programmatically, always set a business key:

```java
scheduler.scheduleRecurring("0 */5 * * * ?", ZoneId.of("UTC"), myService::cleanup)
    .withBusinessKey("cleanup-job")
    .submit();
```

## An `@Recurring` schedule is stored but does not fire

A node fires an `@Recurring` schedule only if its own code declares the method and the node has stored
the schedule at startup. Look for these log messages of `RecurringJobProcessor`:

| Log message | Meaning | What to do |
|---|---|---|
| INFO, the store holds `@Recurring` schedules that this node's code does not declare or has disabled | The method was removed, disabled or given another id, or the schedule belongs to another version or application | Check whether a running node with another version or application declares it. If so, do nothing. Otherwise cancel it as shown below |
| ERROR, this node does not fire the `@Recurring` schedules, because registration failed | The store refused the schedule or was not reachable at startup. An error before it has the cause | Remove the cause. The message says whether Ratchet tries again every 60 seconds or you have to restart the node. Spring Boot and Micronaut applications do not start in this case |
| ERROR, invalid cron expression, invalid time zone or skipped method | The annotation or the method is not valid | Correct it and deploy again |

```java
scheduler.cancelRecurringJobByBusinessKey("nightly-report");
```

The messages also name a schedule that you moved from an `@Recurring` method to the programmatic API, until
your code registers it again. This can happen after the upgrade to 0.7.0, because earlier versions did not
record the move.

If schedules disappear from the store when a node starts, look for nodes with a Ratchet version before
0.7.0, and for `ratchet.recurring.delete-undeclared-on-startup=true`. Both delete the schedules that the
starting node does not declare.

## Recurring schedule cannot be read or cannot run

**Symptom:** One recurring schedule does not run, and the log contains one of these errors:

```
Recurring schedule 0197... (business key nightly-report) is due, but this node cannot read it: ...
Recurring schedule 0197... (business key nightly-report) is due, but it cannot run, because ...
```

Ratchet skips the schedule and still runs the others. It does not change the stored row. Each error
appears about once every 10 minutes while the problem lasts. Ratchet names at most 100 schedules in
that time and then logs one more error that says there are others.

| The error names | Meaning | What to do |
|---|---|---|
| `KeyNotFoundException` | The key of the stored arguments was removed | Make the old key available again. See [Key rotation](../advanced/payload-encryption.md#key-rotation) |
| `PayloadDecryptionException` | The key was found, but the value cannot be decrypted. The key is the wrong one, the encryption engine that wrote the value is not installed, or the value is damaged | Check that the key provider returns the original key and that the engine is installed. If both are right, the value is damaged: cancel the schedule and create it again |
| `UnsupportedEnvelopeVersionException` | A newer Ratchet version wrote the schedule | Upgrade this node. Do not cancel the schedule, because upgraded nodes can run it |
| `EncryptionConfigurationException` | The schedule is encrypted and this node has no encryption configured | Configure the same encryption on every node |
| `IllegalArgumentException` or another class, "cannot read it" | The stored row has a value that this version does not know, or its JSON is damaged. Another class can also come from your own `KeyProvider` or `PayloadSerializer`, or from a bug in Ratchet | Upgrade the node if a newer version wrote the row. If the class comes from your own code, fix it. A `KeyProvider` that cannot reach its key service must throw `KeyProviderUnavailableException`. Otherwise, cancel the schedule and create it again |
| Any class, "cannot run" | The cron expression, the time zone or another stored setting is not valid | Cancel the schedule and create it again with valid settings |

To cancel the schedule, use its business key:

```java
scheduler.cancelRecurringJobByBusinessKey("nightly-report");
```

This works when the schedule cannot be read. Calls that have to read the schedule fail until it is
readable again: cancel, pause and resume by job ID. The list of recurring schedules still shows it. It sets
`dataUnreadable()` to `true` for every schedule whose stored values a node cannot read, whatever the error
class. A schedule without a payload counts as such, and on MongoDB so does a damaged tags array.

An encrypted schedule that holds no encrypted value, because neither its payload nor a callback has an
argument list, is different on a node without encryption. The node can read its stored values, so the list
shows it with `dataUnreadable()` set to `false`. The node still
cannot encrypt the jobs that the schedule would start, so the schedule does not run there. Only the log
shows it, with the `EncryptionConfigurationException` line from the table:

```
Recurring schedule 0197... (business key nightly-report) is due, but this node cannot read it: run.ratchet.api.exception.EncryptionConfigurationException: ...
```

When a schedule becomes readable after missing some runs, its
[misfire policy](../concepts/scheduling.md#downtime-and-misfires) decides which of them still happen.

## A job that waits for a signal does not time out

Look for this line in the log.

```text
Job <id> waits for a signal and its timeout has passed, but the timeout could not be processed. The job stays WAITING and is tried again. Other jobs still time out.
```

The job stays `WAITING`. Ratchet tries again on a later pass. Other jobs still time out.
Each node logs the same error about once every 10 minutes per job. It names at most 100 jobs
in that time.

Check the cause in the log.

- If a newer version of Ratchet encrypted the job, upgrade the node to a version that can read it.
- If the database reports a short problem, such as a lock timeout, wait for the next try.

A key service outage logs the warning `Signal timeout scan failed`, caused by a
`KeyProviderUnavailableException`. The scan stops at the first job that needs the key service, and the next
scan goes on behind it, so other jobs still time out. Ratchet tries that job again later. Wait until the key
service answers again.

You can still cancel the job. You can also deliver the signal, by its key or by the job ID, unless it has a
payload that Ratchet must encrypt while the key service is away. Delivery by key encrypts a payload whenever encryption is configured. Delivery by job ID encrypts it
when encryption is on for all jobs or the job itself is encrypted. In that case the call throws and stores
nothing, so deliver the signal again when the key service answers. The job cannot run until a node can read
it.

Damaged data or a removed encryption key does not stop the timeout. The job fails, or goes back to `PENDING`
if it has retries left. Its `onFailure` callback does not run.

## Circuit breaker stuck open

**Symptom:** Jobs for a specific service keep getting rescheduled with the message "Circuit breaker OPEN for service: X"

The built-in circuit breaker uses a sliding window of the last N calls (default 100). When the failure rate exceeds the threshold (default 50%), the circuit opens and stays open for a configured wait duration (default 30 seconds).

**Diagnosis:**

```
INFO: Job 12345 skipped - circuit breaker OPEN for service: PaymentService.charge
```

The circuit breaker transitions:
- **CLOSED** (normal) -- tracks success/failure in a sliding window
- **OPEN** (tripped) -- all calls rejected immediately; waits for the configured duration
- **HALF_OPEN** (testing) -- allows a small number of trial calls; if they succeed, returns to CLOSED; if any fail, returns to OPEN

**Why it gets "stuck":** If the underlying service is still failing when the circuit transitions to HALF_OPEN, the first trial call fails and the circuit immediately reopens. This cycle continues until the service recovers.

**Solutions:**

1. Fix the underlying service failure
2. Temporarily increase the wait duration with `RatchetOptions.circuitBreaker(...)` to reduce retry pressure.
3. If the circuit breaker is not appropriate for your use case, disable it:
   `RatchetOptions.builder().circuitBreaker(cb -> cb.enabled(false)).build()`

**Tuning parameters:**

| Option | Default | Purpose |
|---|---|---|
| `circuitBreaker.profile(DEFAULT).failureRateThreshold` | `50` | Failure percentage to trip the breaker |
| `circuitBreaker.profile(DEFAULT).waitDurationMs` | `30000` | Milliseconds the circuit stays open |
| `circuitBreaker.profile(DEFAULT).slidingWindowSize` | `100` | Sliding window size for rate calculation |
| `circuitBreaker.profile(EXTERNAL_API).failureRateThreshold` | `60` | Failure rate for external service profiles |
| `RATCHET_CB_EXTERNAL_API_WAIT_MS` | `60000` | Wait duration for external service profiles |

## Database constraint violations

**Symptom:** `ConstraintViolationException` or duplicate key errors in the logs.

### Idempotency key violation

```
ERROR: duplicate key value violates unique constraint "uk_idempotency_key"
```

Each job gets a unique idempotency key. Submission first reads the permanent ledger
(`findOriginalJobIdByIdempotencyKey`) and returns the original handle when it finds a reservation.
Single-job and all batch-parent creation, including partitioned batches, use a non-raising reservation insert.
A loser waits for the winner's transaction to end and returns its original handle after commit;
if the winner rolls back, submission can proceed. The caller's transaction stays usable.
On MySQL the wait is bounded by `innodb_lock_wait_timeout`. If the wait times out, submission throws
`RatchetTransientStoreException` and marks the caller's transaction rollback-only. Roll it back and
retry in a new transaction.
With the MongoDB store, the winner's write commits in its own transaction, so rolling back the
winner's caller transaction does not release the key, and the loser returns the original handle.
`DuplicateIdempotencyKeyException` escapes only if the original handle cannot be resolved.
Bulk child inserts retain their failure behavior.

### Active business key violation

`submit()` throws `DuplicateBusinessKeyException` when an active job (PENDING, RUNNING, PAUSED, or WAITING) or a recurring job already holds the business key with a different idempotency key. A RUNNING job that was cancelled also holds it, with status CANCELED, until its body ends (see [Cancelling a running job](../concepts/execution-model.md#cancelling-a-running-job)). Ratchet reports this without a database constraint error. Retrying does not help until the holder releases the key.

Ratchet checks and reserves the business key before writing anything. `DuplicateBusinessKeyException` leaves the caller's transaction usable, so the caller can catch it and commit its own work. This applies to an active job found up front, a recurring holder, a holder that committed during the caller's transaction, and a concurrent winner. A losing submission waits until the winner's transaction ends. It then throws, or succeeds if the winner rolled back. With a custom idempotency key matching the winner's, it returns the winner's handle instead.

`DuplicateIdempotencyKeyException` leaves the caller transaction usable; it escapes submission only when the original handle cannot be resolved. `RatchetTransientStoreException` leaves the transaction rollback-only. If the lookup after a business-key conflict fails, Ratchet throws `RatchetTransientStoreException`; retry in a fresh transaction. A MySQL deadlock victim when two or more submissions wait on a winner that rolls back also needs a fresh transaction. So does a PostgreSQL serialization failure when the caller runs above READ COMMITTED.

On MySQL and SQL Server, after the store reports the conflict, the caller keeps a lock on the holder's key until its transaction ends. The holder's completion waits for that lock. Keep the caller's transaction short.

If this is unexpected, call [`findBusinessKeyHolder`](../api-reference/job-scheduler-service#business-key-lookup) first. It returns the current job or recurring master with its type and status. The answer is a point-in-time pre-check; a later submit can still lose a race.

For a database-level fallback, query the reservation table. It covers both kinds of holder:

```sql
-- owner_table is QUEUE for a one-off job (owner_job_id = scheduler_job.job_id)
-- or RECURRING for a recurring job (owner_job_id = scheduler_recurring_job.id).
-- held_until is set while a cancelled RUNNING job holds the key until its body ends.
SELECT business_key, owner_table, owner_job_id, reserved_at, held_until, held_by_node
FROM scheduler_business_key_reservation
WHERE business_key = 'your-business-key';
```

On MySQL, Oracle and SQL Server `owner_job_id` is the UUID stored as 16 raw bytes. On MongoDB the same data is in the `scheduler_business_key_reservation` collection, with the business key as `_id`.

For a one-off holder, this query shows the job's status. It starts from the reservation, so it also finds a cancelled job that still holds the key. Such a job has left `scheduler_job_queue`, so its live status is empty and its `terminal_status` is `CANCELED`:

```sql
-- One-off jobs only. Live status / scheduled_time are on scheduler_job_queue;
-- terminal_status and created_at are on scheduler_job.
SELECT c.job_id, q.status, c.terminal_status, r.held_until, q.scheduled_time, c.created_at
FROM scheduler_business_key_reservation r
JOIN scheduler_job c ON c.job_id = r.owner_job_id
LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
WHERE r.business_key = 'your-business-key'
  AND r.owner_table = 'QUEUE';
```

## Timeout behavior

**Symptom:** Jobs are killed after a period of time with "Hard timeout exceeded."

Ratchet enforces timeouts using a watchdog thread that monitors each job execution:

1. **Soft timeout** (default 80% of limit): Logs a warning but does not interrupt the job
2. **Cancellation request** (limit minus `ratchet.timeout.cancellation-grace-seconds`, off by default): Sets `JobContext.isCancellationRequested()` so a cooperative job can stop at a safe point
3. **Hard timeout** (100% of limit): Cancels the attempt, interrupts the job body if it is still running, and handles the attempt as a timeout

```
WARNING: Job 12345 approaching timeout - 80% threshold reached. Elapsed: 24m 0s, Timeout: 1800s
SEVERE: Job 12345 exceeded timeout of 1800s. Cancelling execution. Elapsed: 30m 1s
```

**Configuration:**

- Per-job timeout: set `timeoutSec` on the job entity (via `JobBuilder.withTimeout()`)
- Global default: `RatchetOptions.timeout(t -> t.defaultSlaSeconds(...))` (default 1800 seconds / 30 minutes)
- Soft timeout percentage: `RatchetOptions.timeout(t -> t.softTimeoutPercent(...))` (default 80)
- Cancellation grace: `RatchetOptions.timeout(t -> t.cancellationGraceSeconds(...))` (default 0, no early request)

**Important:** When the job body is still running at the hard timeout, the watchdog interrupts it with `Future.cancel(true)`, which sets the thread's interrupt flag. Your job code must check `Thread.interrupted()` or handle `InterruptedException` to stop cleanly. If your job ignores interrupts (e.g., stuck in a tight CPU loop with no blocking calls), the timeout cannot forcefully kill it. To avoid the interrupt altogether, set a cancellation grace and check `JobContext.throwIfCancellationRequested()` between units of work. See [Stopping at a safe point](../concepts/execution-model.md#stopping-at-a-safe-point).

**After timeout:** If the job has retries remaining, it is rescheduled for another attempt. If retries are exhausted, it moves to the DLQ.

**A job that finished runs again:** A job body can return successfully just after the watchdog has counted the timeout against the attempt. Ratchet then discards the result, even if the job still shows RUNNING, and the job runs again under the watchdog's retry, or moves to the DLQ when no retries are left. See [Timeout Handling](../concepts/execution-model.md#timeout-handling).

## Jobs stay RUNNING after the application stops

When the application stops, Ratchet hands back the claims of jobs that are still running, so another node can run them at once. If the jobs stay `RUNNING` until orphan recovery takes them back, look for this warning in the server log:

```
Failed to stop job execution coordinator: ... No Pool Meta Data object associated with the pool
```

On GlassFish and Payara, it means that the server removed the application's own connection pool before Ratchet stopped. This happens with a pool in an EAR's `META-INF/glassfish-resources.xml`. The server log can also show `RAR8067` lines, which mean that a poll made the server build the pool again. Define the EAR's data source as [Connection pools on GlassFish and Payara](/getting-started/configuration#connection-pools-on-glassfish-and-payara) describes.

## Thread pool exhaustion

**Symptom:** Jobs stay in PENDING even though the poller is running and claiming jobs.

Ratchet uses type-isolated thread pools with semaphore-based concurrency limits. Each job execution type has its own pool:

| Job Type | Default Pool Size | RatchetOptions key |
|---|---|---|
| `SINGLE` | 20 | `execution.maxConcurrency("SINGLE", ...)` |
| `RECURRING` | 5 | `execution.maxConcurrency("RECURRING", ...)` |
| `BATCH_CHILD` | 30 | `execution.maxConcurrency("BATCH_CHILD", ...)` |
| `BATCH_PARENT` | 2 | `execution.maxConcurrency("BATCH_PARENT", ...)` |
| `CHAIN_STEP` | 10 | `execution.maxConcurrency("CHAIN_STEP", ...)` |

When a pool is at capacity, the poller skips claiming jobs of that type. Look for:

```
Thread pool 'ratchet' initialized with semaphore-based accounting
```

**Diagnosis:**

```sql
-- Check how many jobs are currently RUNNING per type. RUNNING is live state on
-- scheduler_job_queue (job_type is denormalized there).
SELECT job_type, COUNT(*) as running
FROM scheduler_job_queue
WHERE status = 'RUNNING'
GROUP BY job_type
ORDER BY running DESC;
```

If the running count equals the pool size for a type, the pool is saturated.

**Solutions:**

1. **Increase pool size** for the bottleneck type via environment variables
2. **Switch the default threading mode to virtual** to remove fixed pool limits:
   ```bash
   export RATCHET_WORKER_DEFAULT_THREADING_MODE=virtual
   export RATCHET_WORKER_VIRTUAL_EXECUTOR_JNDI=java:app/concurrent/MyVirtualExecutor
   ```
   The virtual pool still has configurable concurrency limits (default 1000 per type) to prevent unbounded growth.
3. **Check for stuck jobs** -- long-running jobs hold their thread slot until they complete or timeout:
   ```sql
   -- RUNNING / picked_at are live state on scheduler_job_queue.
   SELECT job_id, job_type, picked_at,
          EXTRACT(EPOCH FROM (NOW() - picked_at)) / 60 as running_minutes
   FROM scheduler_job_queue
   WHERE status = 'RUNNING'
   ORDER BY picked_at ASC
   LIMIT 10;
   ```

## CDI wiring problems

**Symptom:** `UnsatisfiedResolutionException` or `AmbiguousResolutionException` at deployment time.

### Missing SPI implementations

Ratchet requires several SPI beans to be present in the CDI container. If you see unsatisfied dependency errors, check that you have:

1. A `JobStore` implementation on the classpath (e.g., `ratchet-store-mysql`, `ratchet-store-postgresql`, or `ratchet-store-oracle`)
2. An `ExecutorProvider` bean (Ratchet provides `DefaultExecutorProvider`)
3. A `MetricsCollector` bean (Ratchet provides `NoOpMetricsCollector`)

### Bean resolution failures during execution

```
IllegalStateException: Cannot run job method processData: this node has no usable bean of class
com.myapp.MyService. Make the class a bean, or use a static method that takes the data as arguments.
```

An instance method runs on the bean of its class on the worker. The object that you used when you
submitted the job is not stored. See
[Instance methods run on a bean](../api-reference/functional-interfaces.md#instance-methods-run-on-a-bean).

The cause of the exception in the log says why the bean could not be used. Check these points on the
node that ran the job:

- The class is a managed bean, for example with a scope such as `@ApplicationScoped`
- The class is in a bean archive, so that CDI scans it
- Exactly one bean has this class. If there are several, Ratchet cannot choose one
- The bean's constructor and `@PostConstruct` method do not fail

### Ambiguous ClassPolicy

If you provide a custom `ClassPolicy` without the `@Alternative` and `@Priority` annotations, CDI will see two beans (yours and the default from `RatchetProducer`) and throw an `AmbiguousResolutionException`.

```java
// Correct way to override
@Alternative
@Priority(APPLICATION)
@ApplicationScoped
public class MyClassPolicy implements ClassPolicy { ... }
```
