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
package run.ratchet.api;

import java.time.Duration;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import run.ratchet.api.internal.RatchetConfigKeys;
import run.ratchet.spi.CallerPrincipalResolver;

/**
 * Immutable CDI-producible runtime options for Ratchet.
 *
 * <p>Declared as a non-final class (not a record) so CDI normal scopes such as
 * {@code @ApplicationScoped} can generate a client proxy around an application's {@code @Produces}
 * bean. Instances are still immutable — all fields are {@code final} and set only through {@link
 * Builder}. Use {@link #builder()} or {@link #defaults()} to construct.
 *
 * @since 0.1
 */
@Incubating
@SuppressWarnings("ClassCanBeRecord")
public class RatchetOptions {

  private static final String DEFAULT_WORKER_THREAD_FACTORY_JNDI =
      "java:comp/DefaultManagedThreadFactory";

  private final PollingOptions polling;
  private final ExecutionOptions execution;
  private final Duration shutdownTimeout;
  private final NodeOptions node;
  private final RecurringOptions recurring;
  private final RetryBufferOptions retryBuffer;
  private final TimeoutOptions timeout;
  private final MaintenanceOptions maintenance;
  private final SchemaOptions schema;
  private final PayloadOptions payload;
  private final SecurityOptions security;
  private final StoreOptions store;
  private final CircuitBreakerOptions circuitBreaker;
  private final EncryptionOptions encryption;
  private final EventOptions events;
  private final CallerPrincipalResolver callerPrincipalResolver;

  /**
   * No-arg constructor used only by CDI to generate the client proxy subclass. Sets all fields to
   * {@code null}; the proxy never invokes these fields because every method call is intercepted and
   * delegated to the real {@code @Produces} bean instance. Do not invoke directly — use {@link
   * #builder()} or {@link #defaults()}.
   */
  protected RatchetOptions() {
    this.polling = null;
    this.execution = null;
    this.shutdownTimeout = null;
    this.node = null;
    this.recurring = null;
    this.retryBuffer = null;
    this.timeout = null;
    this.maintenance = null;
    this.schema = null;
    this.payload = null;
    this.security = null;
    this.store = null;
    this.circuitBreaker = null;
    this.encryption = null;
    this.events = null;
    this.callerPrincipalResolver = null;
  }

  public RatchetOptions(
      PollingOptions polling,
      ExecutionOptions execution,
      NodeOptions node,
      RecurringOptions recurring,
      RetryBufferOptions retryBuffer,
      TimeoutOptions timeout,
      MaintenanceOptions maintenance,
      SchemaOptions schema,
      PayloadOptions payload,
      SecurityOptions security,
      StoreOptions store,
      CircuitBreakerOptions circuitBreaker,
      EncryptionOptions encryption) {
    this(
        polling,
        execution,
        node,
        recurring,
        retryBuffer,
        timeout,
        maintenance,
        schema,
        payload,
        security,
        store,
        circuitBreaker,
        encryption,
        /* callerPrincipalResolver */ null,
        new EventOptions(false),
        RatchetConfigKeys.SHUTDOWN_TIMEOUT.defaultValue());
  }

  private RatchetOptions(
      PollingOptions polling,
      ExecutionOptions execution,
      NodeOptions node,
      RecurringOptions recurring,
      RetryBufferOptions retryBuffer,
      TimeoutOptions timeout,
      MaintenanceOptions maintenance,
      SchemaOptions schema,
      PayloadOptions payload,
      SecurityOptions security,
      StoreOptions store,
      CircuitBreakerOptions circuitBreaker,
      EncryptionOptions encryption,
      CallerPrincipalResolver callerPrincipalResolver,
      EventOptions events,
      Duration shutdownTimeout) {
    this.polling = Objects.requireNonNull(polling, "polling must not be null");
    this.execution = Objects.requireNonNull(execution, "execution must not be null");
    this.shutdownTimeout = shutdownTimeout;
    this.node = Objects.requireNonNull(node, "node must not be null");
    this.recurring = Objects.requireNonNull(recurring, "recurring must not be null");
    this.retryBuffer = Objects.requireNonNull(retryBuffer, "retryBuffer must not be null");
    this.timeout = Objects.requireNonNull(timeout, "timeout must not be null");
    this.maintenance = Objects.requireNonNull(maintenance, "maintenance must not be null");
    this.schema = Objects.requireNonNull(schema, "schema must not be null");
    this.payload = Objects.requireNonNull(payload, "payload must not be null");
    this.security = Objects.requireNonNull(security, "security must not be null");
    this.store = Objects.requireNonNull(store, "store must not be null");
    this.circuitBreaker = Objects.requireNonNull(circuitBreaker, "circuitBreaker must not be null");
    this.encryption = Objects.requireNonNull(encryption, "encryption must not be null");
    this.events = Objects.requireNonNull(events, "events");
    this.callerPrincipalResolver = callerPrincipalResolver;
  }

  public static RatchetOptions defaults() {
    return builder().build();
  }

  public static Builder builder() {
    return new Builder();
  }

  /**
   * Returns an independent builder seeded from this instance. Mutating the returned builder never
   * affects this instance, and building it without changes yields an instance whose option-group
   * records equal this instance's.
   *
   * @return a new builder seeded from this instance
   */
  // Instances reachable through builder(), toBuilder(), or the public constructor have non-null
  // option groups; CDI intercepts the sole null-valued proxy and delegates without reading them.
  @Incubating
  @SuppressWarnings("DataFlowIssue")
  public Builder toBuilder() {
    Builder builder = new Builder();

    builder.polling.batchSize = polling.batchSize();
    builder.polling.burstDelayMs = polling.burstDelayMs();
    builder.polling.minDelayMs = polling.minDelayMs();
    builder.polling.maxDelayMs = polling.maxDelayMs();
    builder.polling.deepIdleDelayMs = polling.deepIdleDelayMs();
    builder.polling.deepIdleThresholdMs = polling.deepIdleThresholdMs();
    builder.polling.idleThreshold = polling.idleThreshold();
    builder.polling.claimHeadroomFactor = polling.claimHeadroomFactor();

    builder.execution.defaultThreadingMode = execution.defaultThreadingMode();
    builder.execution.queueSize = execution.queueSize();
    builder.execution.maxConcurrency.clear();
    builder.execution.maxConcurrency.putAll(execution.maxConcurrency());
    builder.execution.virtualThreadLimits.clear();
    builder.execution.virtualThreadLimits.putAll(execution.virtualThreadLimits());
    builder.execution.rateLimitsPerMinute.clear();
    builder.execution.rateLimitsPerMinute.putAll(execution.rateLimitsPerMinute());
    builder.execution.jobExecutorJndi = execution.jobExecutorJndi();
    builder.execution.scheduledExecutorJndi = execution.scheduledExecutorJndi();
    builder.execution.threadFactoryJndi = execution.threadFactoryJndi();
    builder.execution.releaseThreads = execution.releaseThreads();
    builder.execution.virtualExecutorJndi = execution.virtualExecutorJndi();
    builder.execution.virtualCounterAccounting = execution.virtualCounterAccounting();

    builder.shutdownTimeout = shutdownTimeout;

    builder.node.nodeId = node.nodeId();
    builder.node.heartbeatIntervalSeconds = node.heartbeatIntervalSeconds();
    builder.node.orphanGraceSeconds = node.orphanGraceSeconds();
    builder.node.maxCrashRedeliveries = node.maxCrashRedeliveries();
    builder.node.orphanScanIntervalSeconds = node.orphanScanIntervalSeconds();
    builder.node.orphanRecoveryLeaseTtlSeconds = node.orphanRecoveryLeaseTtlSeconds();
    builder.node.dynamicHeartbeatEnabled = node.dynamicHeartbeatEnabled();
    builder.node.requireTags = List.copyOf(node.requireTags());
    builder.node.excludeTags = List.copyOf(node.excludeTags());

    builder.recurring.batchLimit = recurring.batchLimit();
    builder.recurring.pollMs = recurring.pollMs();
    builder.recurring.maxPollMs = recurring.maxPollMs();
    builder.recurring.deleteUndeclaredOnStartup = recurring.deleteUndeclaredOnStartup();
    builder.recurring.convergenceWindowSeconds = recurring.convergenceWindowSeconds();
    builder.recurring.leaseTtlSeconds = recurring.leaseTtlSeconds();

    builder.execution.checkpointFlushIntervalMs = execution.checkpointFlushIntervalMs();
    builder.execution.progressFlushIntervalMs = execution.progressFlushIntervalMs();
    builder.execution.maxContinuations = execution.maxContinuations();
    builder.execution.missingTargetGraceSeconds = execution.missingTargetGraceSeconds();
    builder.retryBuffer.drainIntervalMs = retryBuffer.drainIntervalMs();

    builder.timeout.softTimeoutPercent = timeout.softTimeoutPercent();
    builder.timeout.cancellationGraceSeconds = timeout.cancellationGraceSeconds();
    builder.timeout.defaultSlaSeconds = timeout.defaultSlaSeconds();
    builder.timeout.signalTimeoutBatchSize = timeout.signalTimeoutBatchSize();
    builder.timeout.signalTimeoutLeaseTtlSeconds = timeout.signalTimeoutLeaseTtlSeconds();

    builder.maintenance.dlqPurgeEnabled = maintenance.dlqPurgeEnabled();
    builder.maintenance.dlqPurgeCron = maintenance.dlqPurgeCron();
    builder.maintenance.dlqPurgeDays = maintenance.dlqPurgeDays();
    builder.maintenance.jobArchiveEnabled = maintenance.jobArchiveEnabled();
    builder.maintenance.jobArchiveCron = maintenance.jobArchiveCron();
    builder.maintenance.jobRetentionDays = maintenance.jobRetentionDays();
    builder.maintenance.jobArchiveBatchSize = maintenance.jobArchiveBatchSize();
    builder.maintenance.logSaveEnabled = maintenance.logSaveEnabled();
    builder.maintenance.logMinLevel = maintenance.logMinLevel();
    builder.maintenance.logPurgeEnabled = maintenance.logPurgeEnabled();
    builder.maintenance.logPurgeCron = maintenance.logPurgeCron();
    builder.maintenance.logRetentionDays = maintenance.logRetentionDays();
    builder.maintenance.batchRecoveryLeaseTtlSeconds = maintenance.batchRecoveryLeaseTtlSeconds();
    builder.maintenance.batchRecoveryIntervalSeconds = maintenance.batchRecoveryIntervalSeconds();
    builder.maintenance.batchFoldTimeout = maintenance.batchFoldTimeout();
    builder.maintenance.batchMaxPartitions = maintenance.batchMaxPartitions();
    builder.maintenance.batchPartitionGrace = maintenance.batchPartitionGrace();

    builder.schema.autoMigrate = schema.autoMigrate();
    builder.schema.migrationDialect = schema.migrationDialect();
    builder.schema.migrationPrefix = schema.migrationPrefix();

    builder.payload.maxPayloadKb = payload.maxPayloadKb();
    builder.payload.maxResultBytes = payload.maxResultBytes();

    builder.security.allowEmptyClassPolicy = security.allowEmptyClassPolicy();
    builder.security.redactEmails = security.redactEmails();
    builder.security.maskPayloads = security.maskPayloads();

    builder.store.isolationCheckMode = store.isolationCheckMode();
    builder.store.priorityBoostIntervalMinutes = store.priorityBoostIntervalMinutes();
    builder.store.mariadbSnapshotIsolationHint = store.mariadbSnapshotIsolationHint();

    builder.circuitBreaker.enabled = circuitBreaker.enabled();
    builder.circuitBreaker.profiles.clear();
    for (Map.Entry<CircuitBreakerProfile, CircuitBreakerProfileOptions> entry :
        circuitBreaker.profiles().entrySet()) {
      CircuitBreakerProfileOptions profile = entry.getValue();
      builder.circuitBreaker.profiles.put(
          entry.getKey(),
          circuitBreakerProfile(
              profile.failureRateThreshold(),
              profile.slidingWindowSize(),
              profile.waitDurationMs(),
              profile.permittedCallsInHalfOpen(),
              profile.minimumCalls()));
    }

    builder.events.durable = events.durable();
    builder.encryption.enabled = encryption.enabled();
    builder.encryption.writeAlgorithm = encryption.writeAlgorithm();
    builder.callerPrincipalResolver = callerPrincipalResolver;
    return builder;
  }

  private static Map<String, Integer> defaultConcurrency() {
    Map<String, Integer> defaults = new HashMap<>();
    // Keys are JobExecutionType.name() values, but ratchet-api intentionally does not depend on
    // the store module that owns that enum.
    defaults.put("SINGLE", 20);
    defaults.put("RECURRING", 5);
    defaults.put("BATCH_CHILD", 30);
    defaults.put("BATCH_PARENT", 2);
    defaults.put("CHAIN_STEP", 10);
    defaults.put("WORKFLOW_BRANCH", 10);
    defaults.put("WORKFLOW_JOIN", 10);
    return defaults;
  }

  private static Map<CircuitBreakerProfile, CircuitBreakerProfileBuilder>
      defaultCircuitBreakerProfiles() {
    Map<CircuitBreakerProfile, CircuitBreakerProfileBuilder> profiles =
        new EnumMap<>(CircuitBreakerProfile.class);
    profiles.put(CircuitBreakerProfile.DEFAULT, circuitBreakerProfile(50.0f, 100, 30000L, 3, 5));
    profiles.put(CircuitBreakerProfile.FAST, circuitBreakerProfile(50.0f, 20, 10000L, 2, 3));
    profiles.put(CircuitBreakerProfile.CRITICAL, circuitBreakerProfile(75.0f, 200, 60000L, 5, 10));
    profiles.put(
        CircuitBreakerProfile.EXTERNAL_API, circuitBreakerProfile(60.0f, 50, 60000L, 3, 5));
    profiles.put(CircuitBreakerProfile.CLAIM_PATH, circuitBreakerProfile(50.0f, 20, 5000L, 1, 5));
    return profiles;
  }

  private static CircuitBreakerProfileBuilder circuitBreakerProfile(
      float failureRateThreshold,
      int slidingWindowSize,
      long waitDurationMs,
      int permittedCallsInHalfOpen,
      int minimumCalls) {
    CircuitBreakerProfileBuilder builder = new CircuitBreakerProfileBuilder();
    builder.failureRateThreshold = failureRateThreshold;
    builder.slidingWindowSize = slidingWindowSize;
    builder.waitDurationMs = waitDurationMs;
    builder.permittedCallsInHalfOpen = permittedCallsInHalfOpen;
    builder.minimumCalls = minimumCalls;
    return builder;
  }

  private static String normalizeKey(String key) {
    String normalized = requireText("key", key).trim().replace('-', '_').toUpperCase(Locale.ROOT);
    if (normalized.isEmpty()) {
      throw new IllegalArgumentException("key must not be blank");
    }
    return normalized;
  }

  private static String requireText(String name, String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value.trim();
  }

  private static int atLeast(String name, int value, int minInclusive) {
    if (value < minInclusive) {
      throw new IllegalArgumentException(name + " must be at least " + minInclusive);
    }
    return value;
  }

  private static String requireNonBlank(String name, String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  private static String blankToNull(String value) {
    return (value == null || value.isBlank()) ? null : value.trim();
  }

  private static long atLeast(String name, long value, long minInclusive) {
    if (value < minInclusive) {
      throw new IllegalArgumentException(name + " must be at least " + minInclusive);
    }
    return value;
  }

  private static long atMost(String name, long value, long maxInclusive) {
    if (value > maxInclusive) {
      throw new IllegalArgumentException(name + " must be at most " + maxInclusive);
    }
    return value;
  }

  private static void requireNotGreater(
      String lowerName, long lowerValue, String upperName, long upperValue) {
    if (lowerValue > upperValue) {
      throw new IllegalArgumentException(lowerName + " must not exceed " + upperName);
    }
  }

  /** Returns the polling configuration. */
  public PollingOptions polling() {
    return polling;
  }

  /** Returns the execution configuration. */
  public ExecutionOptions execution() {
    return execution;
  }

  /** Returns the CDI shutdown drain timeout. Zero skips waiting for accepted work. */
  public Duration shutdownTimeout() {
    return shutdownTimeout;
  }

  /** Returns the node configuration. */
  public NodeOptions node() {
    return node;
  }

  /** Returns the recurring job configuration. */
  public RecurringOptions recurring() {
    return recurring;
  }

  /** Returns the retry buffer configuration. */
  public RetryBufferOptions retryBuffer() {
    return retryBuffer;
  }

  /** Returns the timeout configuration. */
  public TimeoutOptions timeout() {
    return timeout;
  }

  /** Returns the maintenance configuration. */
  public MaintenanceOptions maintenance() {
    return maintenance;
  }

  /** Returns the schema migration configuration. */
  public SchemaOptions schema() {
    return schema;
  }

  /** Returns the payload configuration. */
  public PayloadOptions payload() {
    return payload;
  }

  /** Returns the security configuration. */
  public SecurityOptions security() {
    return security;
  }

  /** Returns the store configuration. */
  public StoreOptions store() {
    return store;
  }

  /** Returns the circuit breaker configuration. */
  public CircuitBreakerOptions circuitBreaker() {
    return circuitBreaker;
  }

  /** Returns the payload-encryption configuration. */
  @Incubating
  public EncryptionOptions encryption() {
    return encryption;
  }

  /**
   * Returns the application-supplied caller-principal resolver, or {@code null} if none is
   * configured. When {@code null}, caller-principal resolution falls back to {@code
   * run.ratchet.ri.security.CallerPrincipalProvider} — today's behavior.
   *
   * @see CallerPrincipalResolver for the proxy-discipline contract an application MUST follow when
   *     supplying one.
   */
  @Incubating
  public @Nullable CallerPrincipalResolver callerPrincipalResolver() {
    return callerPrincipalResolver;
  }

  /**
   * Returns a new instance identical to this one except with the caller-principal resolver set to
   * {@code resolver}. This instance is left unchanged.
   *
   * <p>{@link RatchetOptionsFactory#fromEnvironment} returns a finished, immutable {@code
   * RatchetOptions} rather than a {@link Builder}, so it has no way to accept a resolver — a
   * resolver is code, not environment-sourced configuration, and cannot travel through the
   * factory's config-source chain. This method is the attachment point for that case:
   *
   * <pre>{@code
   * RatchetOptionsFactory.fromEnvironment(overlay)
   *     .withCallerPrincipalResolver(() ->
   *         currentUser.isSet() ? Optional.of(currentUser.get()) : Optional.empty());
   * }</pre>
   *
   * @see CallerPrincipalResolver for the proxy-discipline contract the supplied resolver MUST
   *     follow.
   */
  @Incubating
  public RatchetOptions withCallerPrincipalResolver(CallerPrincipalResolver resolver) {
    return new RatchetOptions(
        polling,
        execution,
        node,
        recurring,
        retryBuffer,
        timeout,
        maintenance,
        schema,
        payload,
        security,
        store,
        circuitBreaker,
        encryption,
        resolver,
        events,
        shutdownTimeout);
  }

  public enum IsolationCheckMode {
    WARN,
    FAIL,
    DISABLE
  }

  /**
   * Selects which configured executor pool a job runs on by default when the job itself specifies
   * no target. {@link #PLATFORM} is always available; {@link #VIRTUAL} requires a configured
   * virtual executor and otherwise falls back to platform.
   */
  public enum ThreadingMode {
    PLATFORM(ExecutorTargets.PLATFORM),
    VIRTUAL(ExecutorTargets.VIRTUAL);

    private final String target;

    ThreadingMode(String target) {
      this.target = target;
    }

    /** Returns the reserved execution-target name this mode resolves to. */
    public String target() {
      return target;
    }
  }

  /**
   * Poller cadence and claim-loop tuning.
   *
   * @param batchSize maximum number of jobs claimed per poller tick
   * @param burstDelayMs delay in milliseconds between consecutive ticks while work was available on
   *     the previous tick
   * @param minDelayMs minimum idle delay in milliseconds applied by the backoff scheduler
   * @param maxDelayMs maximum idle delay in milliseconds applied by the backoff scheduler; must be
   *     {@code >= minDelayMs}
   * @param deepIdleDelayMs delay in milliseconds applied once the deep-idle threshold is reached
   * @param deepIdleThresholdMs idle duration in milliseconds after which {@code deepIdleDelayMs}
   *     replaces the normal backoff
   * @param idleThreshold number of consecutive empty ticks before backoff begins ramping
   * @param claimHeadroomFactor headroom multiplier applied to free-slot calculations; {@code 0}
   *     disables the headroom adjustment
   */
  public record PollingOptions(
      int batchSize,
      long burstDelayMs,
      long minDelayMs,
      long maxDelayMs,
      long deepIdleDelayMs,
      long deepIdleThresholdMs,
      int idleThreshold,
      int claimHeadroomFactor) {

    public PollingOptions {
      requireNotGreater("minDelayMs", minDelayMs, "maxDelayMs", maxDelayMs);
    }
  }

  /**
   * Execution-pool wiring: target executor JNDI names, queue size, and per-execution-type
   * concurrency / virtual-thread / rate caps.
   *
   * @param defaultThreadingMode default threading mode applied when a job pins no execution target;
   *     defaults to {@link ThreadingMode#PLATFORM}
   * @param queueSize bounded queue length used by the in-process fallback executor
   * @param maxConcurrency map of execution-type name to maximum concurrent executions; missing keys
   *     fall back to the per-type defaults
   * @param virtualThreadLimits map of execution-type name to virtual-thread cap; missing keys mean
   *     no virtual-thread cap is applied
   * @param rateLimitsPerMinute map of execution-type name to per-minute rate limit; missing keys
   *     mean no rate limit is applied
   * @param jobExecutorJndi JNDI name of the {@code ManagedExecutorService} that runs jobs
   * @param scheduledExecutorJndi JNDI name of the {@code ManagedScheduledExecutorService} used for
   *     scheduled work
   * @param threadFactoryJndi JNDI name of the {@code ManagedThreadFactory} used by release retries
   *     and bundled cluster coordinators for listener loops and dispatch pools
   * @param releaseThreads number of release threads, at least 1; defaults to 2
   * @param virtualExecutorJndi JNDI name of the {@code ManagedExecutorService} used for
   *     virtual-thread execution; when blank, virtual-targeted jobs fall back to the platform pool
   * @param virtualCounterAccounting {@code true} to use lock-free counter accounting for the
   *     virtual pool instead of the default semaphore bound
   * @param maxContinuations positive lifetime continuation limit
   * @param progressFlushIntervalMs positive delay in milliseconds before flushing progress
   * @param checkpointFlushIntervalMs positive delay in milliseconds before flushing committed
   *     checkpoints
   * @param missingTargetGraceSeconds how long, in seconds, a job is handed back to other nodes when
   *     this node does not have its class, method, callback or workflow condition, or cannot decode
   *     its stored data, such as damaged JSON; 0 never hands it back. Encrypted data that cannot be
   *     read when the job is loaded does not use this limit; see {@link
   *     ExecutionBuilder#missingTargetGraceSeconds(long)}
   */
  public record ExecutionOptions(
      ThreadingMode defaultThreadingMode,
      int queueSize,
      Map<String, Integer> maxConcurrency,
      Map<String, Integer> virtualThreadLimits,
      Map<String, Integer> rateLimitsPerMinute,
      String jobExecutorJndi,
      String scheduledExecutorJndi,
      String threadFactoryJndi,
      int releaseThreads,
      String virtualExecutorJndi,
      boolean virtualCounterAccounting,
      long checkpointFlushIntervalMs,
      long progressFlushIntervalMs,
      int maxContinuations,
      long missingTargetGraceSeconds) {

    public ExecutionOptions(
        ThreadingMode defaultThreadingMode,
        int queueSize,
        Map<String, Integer> maxConcurrency,
        Map<String, Integer> virtualThreadLimits,
        Map<String, Integer> rateLimitsPerMinute,
        String jobExecutorJndi,
        String scheduledExecutorJndi,
        String virtualExecutorJndi,
        boolean virtualCounterAccounting) {
      this(
          defaultThreadingMode,
          queueSize,
          maxConcurrency,
          virtualThreadLimits,
          rateLimitsPerMinute,
          jobExecutorJndi,
          scheduledExecutorJndi,
          DEFAULT_WORKER_THREAD_FACTORY_JNDI,
          2,
          virtualExecutorJndi,
          virtualCounterAccounting,
          1000L,
          10000L,
          1000,
          3600L);
    }

    public ExecutionOptions {
      atLeast("releaseThreads", releaseThreads, 1);
      atLeast("checkpointFlushIntervalMs", checkpointFlushIntervalMs, 1L);
      atLeast("progressFlushIntervalMs", progressFlushIntervalMs, 1L);
      atLeast("maxContinuations", maxContinuations, 1);
      atLeast("missingTargetGraceSeconds", missingTargetGraceSeconds, 0L);
      maxConcurrency = Map.copyOf(maxConcurrency);
      virtualThreadLimits = Map.copyOf(virtualThreadLimits);
      rateLimitsPerMinute = Map.copyOf(rateLimitsPerMinute);
      jobExecutorJndi = requireNonBlank("jobExecutorJndi", jobExecutorJndi);
      scheduledExecutorJndi = requireNonBlank("scheduledExecutorJndi", scheduledExecutorJndi);
      threadFactoryJndi = requireNonBlank("threadFactoryJndi", threadFactoryJndi);
      defaultThreadingMode =
          defaultThreadingMode == null ? ThreadingMode.PLATFORM : defaultThreadingMode;
      virtualExecutorJndi = blankToNull(virtualExecutorJndi);
    }

    /**
     * Returns true when a virtual executor pool is configured. A virtual-targeted job falls back to
     * the platform pool when this is false.
     */
    public boolean hasVirtualExecutor() {
      return virtualExecutorJndi != null;
    }

    public int maxConcurrency(String executionTypeName, int defaultValue) {
      return maxConcurrency.getOrDefault(normalizeKey(executionTypeName), defaultValue);
    }

    public int virtualThreadLimit(String executionTypeName, int defaultValue) {
      return virtualThreadLimits.getOrDefault(normalizeKey(executionTypeName), defaultValue);
    }

    public int rateLimitPerMinute(String executionTypeName) {
      return rateLimitsPerMinute.getOrDefault(normalizeKey(executionTypeName), 0);
    }
  }

  /**
   * Node identity, heartbeat cadence, and tag-affinity selection for this scheduler instance.
   *
   * @param nodeId explicit node id; when {@code null} or blank an id is generated at startup
   * @param heartbeatIntervalSeconds interval at which the node reports liveness to the store
   * @param orphanGraceSeconds grace period in seconds before a missed-heartbeat node is considered
   *     dead and its in-flight jobs become eligible for reclaim. Must be at least three times
   *     {@code heartbeatIntervalSeconds}.
   * @param orphanScanIntervalSeconds interval in seconds between orphan-reclaim scans
   * @param dynamicHeartbeatEnabled {@code true} to allow the heartbeat interval to adapt to
   *     observed cluster activity
   * @param requireTags job tags that must be present on the node for a job to be claimed here;
   *     empty list disables the require-list constraint
   * @param excludeTags job tags that, when present on a job, exclude that job from this node
   * @param maxCrashRedeliveries maximum charged redeliveries after node crashes
   * @param orphanRecoveryLeaseTtlSeconds orphan scan lease lifetime in seconds
   */
  public record NodeOptions(
      String nodeId,
      long heartbeatIntervalSeconds,
      long orphanGraceSeconds,
      long orphanScanIntervalSeconds,
      boolean dynamicHeartbeatEnabled,
      List<String> requireTags,
      List<String> excludeTags,
      long orphanRecoveryLeaseTtlSeconds,
      int maxCrashRedeliveries) {

    public NodeOptions {
      if (orphanGraceSeconds / 3 < heartbeatIntervalSeconds) {
        throw new IllegalArgumentException(
            "orphanGraceSeconds ("
                + orphanGraceSeconds
                + ") must be at least "
                + 3 * heartbeatIntervalSeconds
                + ", which is 3 times heartbeatIntervalSeconds ("
                + heartbeatIntervalSeconds
                + ")");
      }
      if (nodeId != null && !nodeId.isBlank()) {
        nodeId = KeyRule.NODE_ID.normalize(nodeId);
      }
      atLeast("maxCrashRedeliveries", maxCrashRedeliveries, 0);
      NodeTagFilter filter =
          new NodeTagFilter(
              requireTags == null ? List.of() : requireTags,
              excludeTags == null ? List.of() : excludeTags);
      requireTags = filter.requireTags();
      excludeTags = filter.excludeTags();
    }

    public Optional<String> explicitNodeId() {
      return nodeId == null || nodeId.isBlank() ? Optional.empty() : Optional.of(nodeId);
    }

    public NodeTagFilter tagFilter() {
      return new NodeTagFilter(requireTags, excludeTags);
    }
  }

  /**
   * Tuning for the recurring-job materializer.
   *
   * @param batchLimit maximum number of recurring jobs materialized per scheduler tick
   * @param pollMs nominal poll interval in milliseconds between materialization runs
   * @param maxPollMs maximum poll interval in milliseconds when no recurring work is due; must be
   *     {@code >= pollMs}
   * @param deleteUndeclaredOnStartup whether a starting node deletes the stored {@code @Recurring}
   *     schedules that its own code does not declare. Leave this off when nodes with different code
   *     share a store, for example during a rolling deployment.
   * @param convergenceWindowSeconds when deletion is on, spares schedules created less than this
   *     many seconds before the node started
   * @param leaseTtlSeconds recurring scheduler lease lifetime in seconds
   */
  public record RecurringOptions(
      int batchLimit,
      long pollMs,
      long maxPollMs,
      boolean deleteUndeclaredOnStartup,
      long convergenceWindowSeconds,
      long leaseTtlSeconds) {

    public RecurringOptions {
      requireNotGreater("pollMs", pollMs, "maxPollMs", maxPollMs);
    }
  }

  /**
   * Tuning for the in-memory retry buffer that batches failed-job retry inserts.
   *
   * @param drainIntervalMs interval in milliseconds between buffer drains to the store
   */
  public record RetryBufferOptions(long drainIntervalMs) {}

  /**
   * Job-execution timeout tuning.
   *
   * @param softTimeoutPercent percentage (1..99) of the configured SLA at which a soft-timeout
   *     warning is emitted
   * @param defaultSlaSeconds default execution SLA in seconds applied to jobs that do not declare
   *     their own; must be between 1 and {@link Integer#MAX_VALUE} inclusive
   * @param signalTimeoutBatchSize maximum number of WAITING jobs scanned per signal-timeout tick
   * @param cancellationGraceSeconds seconds before the hard timeout at which the watchdog requests
   *     cooperative cancellation; must not be negative, and 0 disables the early request
   * @param signalTimeoutLeaseTtlSeconds signal timeout scan lease lifetime in seconds
   */
  public record TimeoutOptions(
      int softTimeoutPercent,
      long defaultSlaSeconds,
      int signalTimeoutBatchSize,
      long cancellationGraceSeconds,
      long signalTimeoutLeaseTtlSeconds) {
    public TimeoutOptions {
      defaultSlaSeconds =
          atMost(
              "defaultSlaSeconds",
              atLeast("defaultSlaSeconds", defaultSlaSeconds, 1L),
              Integer.MAX_VALUE);
      cancellationGraceSeconds = atLeast("cancellationGraceSeconds", cancellationGraceSeconds, 0L);
    }
  }

  /**
   * Background-maintenance schedules: DLQ purge, job archive, log purge.
   *
   * @param dlqPurgeEnabled {@code true} to run the DLQ purge job
   * @param dlqPurgeCron cron expression controlling the DLQ purge cadence
   * @param dlqPurgeDays age in days at which DLQ entries become eligible for purge
   * @param jobArchiveEnabled {@code true} to run the job-archive job
   * @param jobArchiveCron cron expression controlling the job-archive cadence
   * @param jobRetentionDays age in days at which terminal jobs become eligible for archive
   * @param jobArchiveBatchSize maximum number of jobs in each archive batch
   * @param logSaveEnabled save lines from the default job logger
   * @param logMinLevel lowest level to save
   * @param logPurgeEnabled {@code true} to run the execution-log purge job
   * @param logPurgeCron cron expression controlling the log-purge cadence
   * @param logRetentionDays age in days at which execution-log rows become eligible for purge
   * @param batchRecoveryIntervalSeconds interval in seconds between batch recovery scans
   * @param batchRecoveryLeaseTtlSeconds batch recovery lease lifetime in seconds
   * @param batchMaxPartitions maximum partition count
   * @param batchPartitionGrace grace for incomplete child insertion
   * @param batchFoldTimeout stale batch-fold claim lifetime
   */
  public record MaintenanceOptions(
      boolean dlqPurgeEnabled,
      String dlqPurgeCron,
      long dlqPurgeDays,
      boolean jobArchiveEnabled,
      String jobArchiveCron,
      long jobRetentionDays,
      int jobArchiveBatchSize,
      boolean logSaveEnabled,
      String logMinLevel,
      boolean logPurgeEnabled,
      String logPurgeCron,
      long logRetentionDays,
      long batchRecoveryIntervalSeconds,
      long batchRecoveryLeaseTtlSeconds,
      Duration batchFoldTimeout,
      int batchMaxPartitions,
      Duration batchPartitionGrace) {
    public MaintenanceOptions {
      logMinLevel =
          requireText("ratchet.logs.min-level", logMinLevel).trim().toUpperCase(Locale.ROOT);
      if (!Set.of("TRACE", "DEBUG", "INFO", "WARN", "ERROR").contains(logMinLevel))
        throw new IllegalArgumentException(
            "Invalid ratchet.logs.min-level '"
                + logMinLevel
                + "'. Expected TRACE, DEBUG, INFO, WARN or ERROR.");
      Objects.requireNonNull(batchFoldTimeout, "batchFoldTimeout");
      if (batchFoldTimeout.isZero() || batchFoldTimeout.isNegative())
        throw new IllegalArgumentException("Fold timeout must be positive");
      if (batchMaxPartitions < 1)
        throw new IllegalArgumentException("Maximum partitions must be positive");
      if (batchPartitionGrace == null
          || batchPartitionGrace.isNegative()
          || batchPartitionGrace.isZero())
        throw new IllegalArgumentException("Partition grace must be positive");
    }

    /** Returns the maximum number of partitions in a set. */
    @Incubating
    public int batchMaxPartitions() {
      return batchMaxPartitions;
    }

    /** Returns the grace for incomplete child insertion. */
    @Incubating
    public Duration batchPartitionGrace() {
      return batchPartitionGrace;
    }

    /**
     * Returns how long a batch-fold claim stays valid. After this time, batch recovery may retake a
     * fold claim whose node stopped before finishing. This is a claim timeout, not a deadline that
     * interrupts a running fold.
     *
     * @return the fold-claim timeout, always positive
     */
    @Incubating
    public Duration batchFoldTimeout() {
      return batchFoldTimeout;
    }
  }

  /**
   * Schema-migration configuration for SQL stores. See {@code SchemaMigrator} for behavior; this
   * record controls whether migration runs and where the dialect-specific scripts are loaded from.
   *
   * @param autoMigrate {@code true} to run the migrator from the schema-migration lifecycle hook
   * @param migrationDialect explicit dialect identifier (for example {@code mysql} or {@code
   *     postgresql}); empty string asks the store to autodetect
   * @param migrationPrefix classpath prefix of the migration scripts; empty uses the selected
   *     dialect's bundled scripts under {@code ddl/migrations/<dialect id>}
   */
  public record SchemaOptions(
      boolean autoMigrate, String migrationDialect, String migrationPrefix) {}

  /**
   * Limits on job payload and persisted result sizes.
   *
   * @param maxPayloadKb maximum UTF-8 size of each serialized job payload, in 1024-byte units;
   *     measured before encryption framing or database-specific storage overhead
   * @param maxResultBytes maximum persisted job-result size in bytes
   */
  public record PayloadOptions(int maxPayloadKb, long maxResultBytes) {}

  /**
   * Security toggles for the scheduler runtime.
   *
   * @param allowEmptyClassPolicy {@code true} to permit running without a configured {@code
   *     ClassPolicy}; {@code false} (default) fails fast at startup when no policy is bound
   * @param redactEmails {@code true} to redact email-shaped strings from sanitized exception text
   *     before persistence or lifecycle-event publication
   * @param maskPayloads {@code true} to mask sensitive fields in structured payloads returned from
   *     a read API — the {@code params} map and trace context on a job detail, plus the serialized
   *     job result; {@code false} (default) leaves them unmasked. Map masking is key-based and
   *     result masking walks the serialized JSON; free-text fields such as {@code lastError} are
   *     not masked. The durable store payload is never affected.
   */
  public record SecurityOptions(
      boolean allowEmptyClassPolicy, boolean redactEmails, boolean maskPayloads) {}

  /**
   * Store-layer tuning.
   *
   * @param isolationCheckMode action taken when the configured transaction isolation level differs
   *     from the store's recommended level
   * @param priorityBoostIntervalMinutes interval in minutes at which long-waiting pending jobs are
   *     promoted to a higher effective priority; {@code 0} disables the boost
   * @param mariadbSnapshotIsolationHint whether Ratchet runs its own statements with the
   *     innodb_snapshot_isolation check off on MariaDB servers that support it. Defaults to true.
   *     MySQL ignores this setting.
   */
  public record StoreOptions(
      IsolationCheckMode isolationCheckMode,
      int priorityBoostIntervalMinutes,
      boolean mariadbSnapshotIsolationHint) {}

  /**
   * Circuit-breaker configuration container; holds the per-profile thresholds keyed by {@link
   * CircuitBreakerProfile}.
   *
   * @param enabled {@code true} to enable circuit-breaker enforcement; when {@code false} all calls
   *     pass through unmonitored
   * @param profiles per-profile thresholds; defensively copied at construction
   */
  @Incubating
  public record CircuitBreakerOptions(
      boolean enabled, Map<CircuitBreakerProfile, CircuitBreakerProfileOptions> profiles) {

    public CircuitBreakerOptions {
      profiles = Map.copyOf(profiles);
    }

    /**
     * Returns the configured options for a profile.
     *
     * @param profile profile to look up
     * @return configured options, or {@code null} if no options were configured for the profile
     */
    public @Nullable CircuitBreakerProfileOptions profile(CircuitBreakerProfile profile) {
      return profiles.get(profile);
    }
  }

  /**
   * Thresholds for a single circuit-breaker profile.
   *
   * @param failureRateThreshold failure-rate percentage (0.0..100.0) at which the breaker
   *     transitions from CLOSED to OPEN
   * @param slidingWindowSize size of the sliding window used to compute the failure rate
   * @param waitDurationMs duration in milliseconds the breaker stays OPEN before transitioning to
   *     HALF_OPEN
   * @param permittedCallsInHalfOpen number of trial calls allowed while in HALF_OPEN
   * @param minimumCalls minimum number of recorded calls required before the failure rate is
   *     evaluated
   */
  @Incubating
  public record CircuitBreakerProfileOptions(
      float failureRateThreshold,
      int slidingWindowSize,
      long waitDurationMs,
      int permittedCallsInHalfOpen,
      int minimumCalls) {}

  /**
   * Deployment-wide payload-encryption switch and write-algorithm selection.
   *
   * <p>A single on/off covering every protected surface of an opted-in job; there is no per-surface
   * global selection in this version. Off by default, and a disabled deployment produces
   * byte-identical storage to one with no encryption configured. When {@code true}, every job is
   * treated as opted in, the same as calling {@link JobBuilder#withEncryptedPayload()} on each.
   *
   * <p>{@code writeAlgorithm} names the algorithm new writes use when more than one {@link
   * run.ratchet.spi.PayloadEncryption} engine is installed — the seam for algorithm rotation, where
   * an old engine stays installed to decrypt not-yet-drained rows while a new engine takes over
   * writes. It may be left {@code null} when exactly one engine is installed (that engine is used);
   * it is required, and must name an installed engine, when several are.
   *
   * @param enabled {@code true} to encrypt protected surfaces for all jobs
   * @param writeAlgorithm the algorithm id new writes use, or {@code null} to use the sole
   *     installed engine
   */
  @Incubating
  public record EncryptionOptions(boolean enabled, String writeAlgorithm) {}

  public record EventOptions(boolean durable) {}

  public EventOptions events() {
    return events;
  }

  public static final class EventBuilder {
    private boolean durable;

    public EventBuilder durable(boolean value) {
      durable = value;
      return this;
    }

    private EventOptions build() {
      return new EventOptions(durable);
    }
  }

  public static final class Builder {
    private final EventBuilder events = new EventBuilder();

    public Builder events(Consumer<EventBuilder> customizer) {
      customizer.accept(events);
      return this;
    }

    private final PollingBuilder polling = new PollingBuilder();
    private final ExecutionBuilder execution = new ExecutionBuilder();
    private Duration shutdownTimeout = RatchetConfigKeys.SHUTDOWN_TIMEOUT.defaultValue();
    private final NodeBuilder node = new NodeBuilder();
    private final RecurringBuilder recurring = new RecurringBuilder();
    private final RetryBufferBuilder retryBuffer = new RetryBufferBuilder();
    private final TimeoutBuilder timeout = new TimeoutBuilder();
    private final MaintenanceBuilder maintenance = new MaintenanceBuilder();
    private final SchemaBuilder schema = new SchemaBuilder();
    private final PayloadBuilder payload = new PayloadBuilder();
    private final SecurityBuilder security = new SecurityBuilder();
    private final StoreBuilder store = new StoreBuilder();
    private final CircuitBreakerBuilder circuitBreaker = new CircuitBreakerBuilder();
    private final EncryptionBuilder encryption = new EncryptionBuilder();
    private CallerPrincipalResolver callerPrincipalResolver;

    private Builder() {}

    public Builder polling(Consumer<PollingBuilder> customizer) {
      customizer.accept(polling);
      return this;
    }

    public Builder execution(Consumer<ExecutionBuilder> customizer) {
      customizer.accept(execution);
      return this;
    }

    /** Sets the CDI shutdown drain timeout. Zero skips waiting for accepted work. */
    public Builder shutdownTimeout(Duration shutdownTimeout) {
      this.shutdownTimeout = RatchetConfigKeys.validateShutdownTimeout(shutdownTimeout);
      return this;
    }

    public Builder node(Consumer<NodeBuilder> customizer) {
      customizer.accept(node);
      return this;
    }

    public Builder recurring(Consumer<RecurringBuilder> customizer) {
      customizer.accept(recurring);
      return this;
    }

    public Builder retryBuffer(Consumer<RetryBufferBuilder> customizer) {
      customizer.accept(retryBuffer);
      return this;
    }

    public Builder timeout(Consumer<TimeoutBuilder> customizer) {
      customizer.accept(timeout);
      return this;
    }

    public Builder maintenance(Consumer<MaintenanceBuilder> customizer) {
      customizer.accept(maintenance);
      return this;
    }

    public Builder schema(Consumer<SchemaBuilder> customizer) {
      customizer.accept(schema);
      return this;
    }

    public Builder payload(Consumer<PayloadBuilder> customizer) {
      customizer.accept(payload);
      return this;
    }

    public Builder security(Consumer<SecurityBuilder> customizer) {
      customizer.accept(security);
      return this;
    }

    public Builder store(Consumer<StoreBuilder> customizer) {
      customizer.accept(store);
      return this;
    }

    @Incubating
    public Builder circuitBreaker(Consumer<CircuitBreakerBuilder> customizer) {
      customizer.accept(circuitBreaker);
      return this;
    }

    @Incubating
    public Builder encryption(Consumer<EncryptionBuilder> customizer) {
      customizer.accept(encryption);
      return this;
    }

    /**
     * Sets the application-supplied caller-principal resolver. Leave unset (the default) to resolve
     * the caller principal via {@code run.ratchet.ri.security.CallerPrincipalProvider} instead —
     * today's behavior.
     *
     * @see CallerPrincipalResolver for the proxy-discipline contract the supplied resolver MUST
     *     follow.
     */
    @Incubating
    public Builder callerPrincipalResolver(CallerPrincipalResolver callerPrincipalResolver) {
      this.callerPrincipalResolver = callerPrincipalResolver;
      return this;
    }

    public RatchetOptions build() {
      return new RatchetOptions(
          polling.build(),
          execution.build(),
          node.build(),
          recurring.build(),
          retryBuffer.build(),
          timeout.build(),
          maintenance.build(),
          schema.build(),
          payload.build(),
          security.build(),
          store.build(),
          circuitBreaker.build(),
          encryption.build(),
          callerPrincipalResolver,
          events.build(),
          shutdownTimeout);
    }
  }

  public static final class PollingBuilder {
    private int batchSize = 50;
    private long burstDelayMs = 500L;
    private long minDelayMs = 2000L;
    private long maxDelayMs = 10000L;
    private long deepIdleDelayMs = 30000L;
    private long deepIdleThresholdMs = 60000L;
    private int idleThreshold = 3;
    private int claimHeadroomFactor = 0;

    private PollingBuilder() {}

    public PollingBuilder batchSize(int batchSize) {
      this.batchSize = atLeast("batchSize", batchSize, 1);
      return this;
    }

    public PollingBuilder burstDelayMs(long burstDelayMs) {
      this.burstDelayMs = atLeast("burstDelayMs", burstDelayMs, 0L);
      return this;
    }

    public PollingBuilder minDelayMs(long minDelayMs) {
      this.minDelayMs = atLeast("minDelayMs", minDelayMs, 0L);
      return this;
    }

    public PollingBuilder maxDelayMs(long maxDelayMs) {
      this.maxDelayMs = atLeast("maxDelayMs", maxDelayMs, 1L);
      return this;
    }

    public PollingBuilder deepIdleDelayMs(long deepIdleDelayMs) {
      this.deepIdleDelayMs = atLeast("deepIdleDelayMs", deepIdleDelayMs, 0L);
      return this;
    }

    public PollingBuilder deepIdleThresholdMs(long deepIdleThresholdMs) {
      this.deepIdleThresholdMs = atLeast("deepIdleThresholdMs", deepIdleThresholdMs, 0L);
      return this;
    }

    public PollingBuilder idleThreshold(int idleThreshold) {
      this.idleThreshold = atLeast("idleThreshold", idleThreshold, 0);
      return this;
    }

    public PollingBuilder claimHeadroomFactor(int claimHeadroomFactor) {
      this.claimHeadroomFactor = atLeast("claimHeadroomFactor", claimHeadroomFactor, 0);
      return this;
    }

    private PollingOptions build() {
      requireNotGreater("minDelayMs", minDelayMs, "maxDelayMs", maxDelayMs);
      return new PollingOptions(
          batchSize,
          burstDelayMs,
          minDelayMs,
          maxDelayMs,
          deepIdleDelayMs,
          deepIdleThresholdMs,
          idleThreshold,
          claimHeadroomFactor);
    }
  }

  public static final class ExecutionBuilder {
    private final Map<String, Integer> maxConcurrency = defaultConcurrency();
    private final Map<String, Integer> virtualThreadLimits = new HashMap<>();
    private final Map<String, Integer> rateLimitsPerMinute = new HashMap<>();
    private ThreadingMode defaultThreadingMode = ThreadingMode.PLATFORM;
    private int queueSize = 100;
    private String jobExecutorJndi = "java:comp/DefaultManagedExecutorService";
    private String scheduledExecutorJndi = "java:comp/DefaultManagedScheduledExecutorService";
    private String threadFactoryJndi = DEFAULT_WORKER_THREAD_FACTORY_JNDI;
    private int releaseThreads = 2;
    private String virtualExecutorJndi;
    private boolean virtualCounterAccounting;
    private long checkpointFlushIntervalMs = 1000L;
    private long progressFlushIntervalMs = 10000L;
    private int maxContinuations = 1000;
    private long missingTargetGraceSeconds = 3600L;

    /**
     * Sets the maximum continuations across the life of a job, including retries; defaults to 1000.
     *
     * @param limit lifetime continuation limit, at least 1
     * @return this builder
     * @throws IllegalArgumentException if the limit is less than 1
     */
    public ExecutionBuilder maxContinuations(int limit) {
      maxContinuations = atLeast("maxContinuations", limit, 1);
      return this;
    }

    /**
     * Sets how long a job is handed back to other nodes when this node does not have its class,
     * method, callback or workflow condition, counted from the first time a node found it missing;
     * defaults to 3600 seconds. After that, a job whose class or method is missing fails. If only a
     * callback is missing, the job runs and the callback fails. If only a workflow condition is
     * missing, the job runs, and no conditional branch runs if the decision depends on that
     * condition. A finished batch stays open for the same time. With 0, no job is handed back.
     *
     * <p>The limit also applies to a job whose stored data this node cannot decode, for example
     * damaged JSON or a value of the wrong type. After it, the job fails without a retry and
     * without its {@code onFailure} callback. Encrypted data that cannot be read when the job is
     * loaded does not use the limit. A value that cannot be decrypted, for example because its key
     * was removed, fails the job at its first claim. A value in a newer encryption format, or one
     * that needs the key service while it is away, is handed back with no time limit.
     *
     * @param seconds limit in seconds, at least 0
     * @return this builder
     * @throws IllegalArgumentException if the limit is negative
     */
    public ExecutionBuilder missingTargetGraceSeconds(long seconds) {
      missingTargetGraceSeconds = atLeast("missingTargetGraceSeconds", seconds, 0L);
      return this;
    }

    /** Sets the delay before flushing progress; defaults to 10000 ms. */
    public ExecutionBuilder progressFlushIntervalMs(long intervalMs) {
      progressFlushIntervalMs = atLeast("progressFlushIntervalMs", intervalMs, 1L);
      return this;
    }

    private ExecutionBuilder() {}

    /** Sets the delay before flushing committed checkpoints; defaults to 1000 ms. */
    public ExecutionBuilder checkpointFlushIntervalMs(long intervalMs) {
      checkpointFlushIntervalMs = atLeast("checkpointFlushIntervalMs", intervalMs, 1L);
      return this;
    }

    /**
     * Sets the pool a job runs on when it specifies no target of its own. Defaults to {@link
     * ThreadingMode#PLATFORM}. Selecting {@link ThreadingMode#VIRTUAL} with no virtual executor
     * configured falls back to platform.
     */
    public ExecutionBuilder defaultThreadingMode(ThreadingMode defaultThreadingMode) {
      this.defaultThreadingMode =
          defaultThreadingMode == null ? ThreadingMode.PLATFORM : defaultThreadingMode;
      return this;
    }

    /**
     * Sets the JNDI name of an additional {@code ManagedExecutorService} that backs the virtual
     * pool. Absent (null or blank) means no virtual pool exists and virtual-targeted jobs fall back
     * to platform. As with {@link #jobExecutorJndi(String)}, whether the executor actually runs on
     * virtual threads is the container's decision.
     */
    public ExecutionBuilder virtualExecutorJndi(String virtualExecutorJndi) {
      this.virtualExecutorJndi = virtualExecutorJndi;
      return this;
    }

    /**
     * Opts the virtual pool into lock-free counter accounting instead of the default semaphore
     * bound. Only safe when the deployer has verified the executor is genuinely virtual-thread
     * backed; on a container that backs it with a small platform pool, counter accounting admits
     * far more work than the executor can run. Defaults to semaphore accounting.
     */
    public ExecutionBuilder virtualCounterAccounting(boolean virtualCounterAccounting) {
      this.virtualCounterAccounting = virtualCounterAccounting;
      return this;
    }

    /**
     * Sets the JNDI name of the {@code ManagedExecutorService} that runs jobs. Defaults to the
     * container's {@code java:comp/DefaultManagedExecutorService}. Point this at an executor your
     * application declares (e.g. an EE 11 {@code @ManagedExecutorDefinition(name =
     * "java:app/concurrent/MyVirtualExecutor", virtual = true)}); jobs then run on that executor.
     *
     * <p>Whether those jobs run on <em>virtual</em> threads is the container's decision: {@code
     * virtual = true} is a request a runtime may ignore (Eclipse GlassFish 8 honors it; WildFly 41
     * does not yet, so jobs run on platform threads there). Jakarta exposes no API to verify this
     * at runtime, so Ratchet can neither warn nor guarantee it.
     */
    public ExecutionBuilder jobExecutorJndi(String jobExecutorJndi) {
      this.jobExecutorJndi = requireNonBlank("jobExecutorJndi", jobExecutorJndi);
      return this;
    }

    /**
     * Sets the JNDI name of the {@code ManagedScheduledExecutorService} used for scheduled work.
     * Defaults to the container's {@code java:comp/DefaultManagedScheduledExecutorService}.
     */
    public ExecutionBuilder scheduledExecutorJndi(String scheduledExecutorJndi) {
      this.scheduledExecutorJndi = requireNonBlank("scheduledExecutorJndi", scheduledExecutorJndi);
      return this;
    }

    /**
     * Sets the JNDI name of the {@code ManagedThreadFactory} used by release retries and bundled
     * cluster coordinators. Defaults to the container's {@code
     * java:comp/DefaultManagedThreadFactory}. Some EAR deployments expose only global concurrency
     * resources during early CDI startup; point this at that deployment-specific managed factory
     * when {@code java:comp} is not bound yet.
     */
    public ExecutionBuilder threadFactoryJndi(String threadFactoryJndi) {
      this.threadFactoryJndi = requireNonBlank("threadFactoryJndi", threadFactoryJndi);
      return this;
    }

    public ExecutionBuilder queueSize(int queueSize) {
      this.queueSize = atLeast("queueSize", queueSize, 0);
      return this;
    }

    public ExecutionBuilder maxConcurrency(String executionTypeName, int maxConcurrency) {
      this.maxConcurrency.put(
          normalizeKey(executionTypeName), atLeast("maxConcurrency", maxConcurrency, 0));
      return this;
    }

    public ExecutionBuilder virtualThreadLimit(String executionTypeName, int limit) {
      this.virtualThreadLimits.put(normalizeKey(executionTypeName), atLeast("limit", limit, 0));
      return this;
    }

    public ExecutionBuilder rateLimitPerMinute(String executionTypeName, int limit) {
      this.rateLimitsPerMinute.put(normalizeKey(executionTypeName), atLeast("limit", limit, 0));
      return this;
    }

    /** Sets the release pool size, at least 1; defaults to 2. */
    public ExecutionBuilder releaseThreads(int releaseThreads) {
      this.releaseThreads = atLeast("releaseThreads", releaseThreads, 1);
      return this;
    }

    private ExecutionOptions build() {
      return new ExecutionOptions(
          defaultThreadingMode,
          queueSize,
          maxConcurrency,
          virtualThreadLimits,
          rateLimitsPerMinute,
          jobExecutorJndi,
          scheduledExecutorJndi,
          threadFactoryJndi,
          releaseThreads,
          virtualExecutorJndi,
          virtualCounterAccounting,
          checkpointFlushIntervalMs,
          progressFlushIntervalMs,
          maxContinuations,
          missingTargetGraceSeconds);
    }
  }

  public static final class NodeBuilder {
    private String nodeId;
    private long heartbeatIntervalSeconds = 10L;
    private long orphanGraceSeconds = 60L;
    private long orphanScanIntervalSeconds = 300L;
    private boolean dynamicHeartbeatEnabled = true;
    private List<String> requireTags = List.of();
    private List<String> excludeTags = List.of();

    private long orphanRecoveryLeaseTtlSeconds = 30L;
    private int maxCrashRedeliveries = 3;

    public NodeBuilder maxCrashRedeliveries(int maxCrashRedeliveries) {
      this.maxCrashRedeliveries = atLeast("maxCrashRedeliveries", maxCrashRedeliveries, 0);
      return this;
    }

    private NodeBuilder() {}

    public NodeBuilder orphanRecoveryLeaseTtlSeconds(long orphanRecoveryLeaseTtlSeconds) {
      this.orphanRecoveryLeaseTtlSeconds =
          atLeast("orphanRecoveryLeaseTtlSeconds", orphanRecoveryLeaseTtlSeconds, 1L);
      return this;
    }

    public NodeBuilder nodeId(String nodeId) {
      KeyRule.NODE_ID.rejectControls(nodeId);
      this.nodeId = requireText("nodeId", nodeId);
      return this;
    }

    public NodeBuilder clearNodeId() {
      this.nodeId = null;
      return this;
    }

    public NodeBuilder heartbeatIntervalSeconds(long heartbeatIntervalSeconds) {
      this.heartbeatIntervalSeconds =
          atLeast("heartbeatIntervalSeconds", heartbeatIntervalSeconds, 1L);
      return this;
    }

    public NodeBuilder orphanGraceSeconds(long orphanGraceSeconds) {
      this.orphanGraceSeconds = atLeast("orphanGraceSeconds", orphanGraceSeconds, 0L);
      return this;
    }

    public NodeBuilder orphanScanIntervalSeconds(long orphanScanIntervalSeconds) {
      this.orphanScanIntervalSeconds =
          atLeast("orphanScanIntervalSeconds", orphanScanIntervalSeconds, 1L);
      return this;
    }

    public NodeBuilder dynamicHeartbeatEnabled(boolean dynamicHeartbeatEnabled) {
      this.dynamicHeartbeatEnabled = dynamicHeartbeatEnabled;
      return this;
    }

    public NodeBuilder requireTags(String... tags) {
      this.requireTags = List.of(tags);
      return this;
    }

    public NodeBuilder excludeTags(String... tags) {
      this.excludeTags = List.of(tags);
      return this;
    }

    private NodeOptions build() {
      return new NodeOptions(
          nodeId,
          heartbeatIntervalSeconds,
          orphanGraceSeconds,
          orphanScanIntervalSeconds,
          dynamicHeartbeatEnabled,
          requireTags,
          excludeTags,
          orphanRecoveryLeaseTtlSeconds,
          maxCrashRedeliveries);
    }
  }

  public static final class RecurringBuilder {
    private int batchLimit = 20;
    private long pollMs = 1000L;
    private long maxPollMs = 60000L;
    private boolean deleteUndeclaredOnStartup = false;
    private long convergenceWindowSeconds = 0L;

    private long leaseTtlSeconds = 300L;

    private RecurringBuilder() {}

    public RecurringBuilder leaseTtlSeconds(long leaseTtlSeconds) {
      this.leaseTtlSeconds = atLeast("leaseTtlSeconds", leaseTtlSeconds, 2L);
      return this;
    }

    public RecurringBuilder batchLimit(int batchLimit) {
      this.batchLimit = atLeast("batchLimit", batchLimit, 1);
      return this;
    }

    public RecurringBuilder pollMs(long pollMs) {
      this.pollMs = atLeast("pollMs", pollMs, 1L);
      return this;
    }

    public RecurringBuilder maxPollMs(long maxPollMs) {
      this.maxPollMs = atLeast("maxPollMs", maxPollMs, 1L);
      return this;
    }

    /**
     * Sets whether a starting node deletes the stored {@code @Recurring} schedules that its own
     * code does not declare or has disabled. The default is {@code false}: these schedules stay
     * stored, and the node does not fire them.
     *
     * <p>Turn this on only if all nodes on the store always run the same code. Otherwise an old
     * node that restarts during a rolling deployment deletes the schedules of the new version, and
     * applications that share a store delete each other's schedules. {@link
     * #convergenceWindowSeconds} spares only the schedules created shortly before the start.
     */
    public RecurringBuilder deleteUndeclaredOnStartup(boolean deleteUndeclaredOnStartup) {
      this.deleteUndeclaredOnStartup = deleteUndeclaredOnStartup;
      return this;
    }

    public RecurringBuilder convergenceWindowSeconds(long convergenceWindowSeconds) {
      this.convergenceWindowSeconds =
          atLeast("convergenceWindowSeconds", convergenceWindowSeconds, 0L);
      return this;
    }

    private RecurringOptions build() {
      requireNotGreater("pollMs", pollMs, "maxPollMs", maxPollMs);
      return new RecurringOptions(
          batchLimit,
          pollMs,
          maxPollMs,
          deleteUndeclaredOnStartup,
          convergenceWindowSeconds,
          leaseTtlSeconds);
    }
  }

  public static final class RetryBufferBuilder {
    private long drainIntervalMs = 1000L;

    private RetryBufferBuilder() {}

    public RetryBufferBuilder drainIntervalMs(long drainIntervalMs) {
      this.drainIntervalMs = atLeast("drainIntervalMs", drainIntervalMs, 50L);
      return this;
    }

    private RetryBufferOptions build() {
      return new RetryBufferOptions(drainIntervalMs);
    }
  }

  public static final class TimeoutBuilder {
    private int softTimeoutPercent = 80;
    private long defaultSlaSeconds = 1800L;
    private int signalTimeoutBatchSize = 500;
    private long cancellationGraceSeconds = 0L;

    private long signalTimeoutLeaseTtlSeconds = 120L;

    private TimeoutBuilder() {}

    public TimeoutBuilder signalTimeoutLeaseTtlSeconds(long signalTimeoutLeaseTtlSeconds) {
      this.signalTimeoutLeaseTtlSeconds =
          atLeast("signalTimeoutLeaseTtlSeconds", signalTimeoutLeaseTtlSeconds, 1L);
      return this;
    }

    public TimeoutBuilder softTimeoutPercent(int softTimeoutPercent) {
      if (softTimeoutPercent <= 0 || softTimeoutPercent >= 100) {
        throw new IllegalArgumentException("softTimeoutPercent must be between 1 and 99");
      }
      this.softTimeoutPercent = softTimeoutPercent;
      return this;
    }

    /** Sets the default SLA in seconds, between 1 and {@link Integer#MAX_VALUE} inclusive. */
    public TimeoutBuilder defaultSlaSeconds(long defaultSlaSeconds) {
      this.defaultSlaSeconds =
          atMost(
              "defaultSlaSeconds",
              atLeast("defaultSlaSeconds", defaultSlaSeconds, 1L),
              Integer.MAX_VALUE);
      return this;
    }

    public TimeoutBuilder signalTimeoutBatchSize(int signalTimeoutBatchSize) {
      this.signalTimeoutBatchSize = atLeast("signalTimeoutBatchSize", signalTimeoutBatchSize, 1);
      return this;
    }

    public TimeoutBuilder cancellationGraceSeconds(long cancellationGraceSeconds) {
      this.cancellationGraceSeconds =
          atLeast("cancellationGraceSeconds", cancellationGraceSeconds, 0L);
      return this;
    }

    private TimeoutOptions build() {
      return new TimeoutOptions(
          softTimeoutPercent,
          defaultSlaSeconds,
          signalTimeoutBatchSize,
          cancellationGraceSeconds,
          signalTimeoutLeaseTtlSeconds);
    }
  }

  public static final class MaintenanceBuilder {
    private boolean dlqPurgeEnabled = true;
    private String dlqPurgeCron = "0 0 2 * * ?";
    private long dlqPurgeDays = 90L;
    private boolean jobArchiveEnabled = true;
    private String jobArchiveCron = "0 0 1 * * ?";
    private long jobRetentionDays = 90L;
    private int jobArchiveBatchSize = 1000;
    private boolean logSaveEnabled;
    private String logMinLevel = "INFO";
    private boolean logPurgeEnabled = true;
    private String logPurgeCron = "0 30 2 * * ?";
    private long logRetentionDays = 30L;

    private long batchRecoveryIntervalSeconds = 900L;

    private long batchRecoveryLeaseTtlSeconds = 900L;
    private Duration batchFoldTimeout = Duration.ofMinutes(5);
    private int batchMaxPartitions = 10000;
    private Duration batchPartitionGrace = Duration.ofMinutes(30);

    /** Sets the maximum partition count; must be at least one. */
    @Incubating
    public MaintenanceBuilder batchMaxPartitions(int count) {
      if (count < 1) throw new IllegalArgumentException("Maximum partitions must be positive");
      batchMaxPartitions = count;
      return this;
    }

    /** Sets the positive grace before canceling incomplete partition generations. */
    @Incubating
    public MaintenanceBuilder batchPartitionGrace(Duration grace) {
      if (grace == null || grace.isNegative() || grace.isZero())
        throw new IllegalArgumentException("Partition grace must be positive");
      batchPartitionGrace = grace;
      return this;
    }

    /** Sets the stale fold-claim timeout. */
    @Incubating
    public MaintenanceBuilder batchFoldTimeout(Duration timeout) {
      Objects.requireNonNull(timeout, "timeout");
      if (timeout.isZero() || timeout.isNegative())
        throw new IllegalArgumentException("Fold timeout must be positive");
      batchFoldTimeout = timeout;
      return this;
    }

    private MaintenanceBuilder() {}

    public MaintenanceBuilder batchRecoveryLeaseTtlSeconds(long batchRecoveryLeaseTtlSeconds) {
      this.batchRecoveryLeaseTtlSeconds =
          atLeast("batchRecoveryLeaseTtlSeconds", batchRecoveryLeaseTtlSeconds, 1L);
      return this;
    }

    public MaintenanceBuilder batchRecoveryIntervalSeconds(long batchRecoveryIntervalSeconds) {
      this.batchRecoveryIntervalSeconds =
          atLeast("batchRecoveryIntervalSeconds", batchRecoveryIntervalSeconds, 1L);
      return this;
    }

    public MaintenanceBuilder dlqPurgeEnabled(boolean dlqPurgeEnabled) {
      this.dlqPurgeEnabled = dlqPurgeEnabled;
      return this;
    }

    public MaintenanceBuilder dlqPurgeCron(String dlqPurgeCron) {
      this.dlqPurgeCron = requireText("dlqPurgeCron", dlqPurgeCron);
      return this;
    }

    public MaintenanceBuilder dlqPurgeDays(long dlqPurgeDays) {
      this.dlqPurgeDays = atLeast("dlqPurgeDays", dlqPurgeDays, 0L);
      return this;
    }

    public MaintenanceBuilder jobArchiveEnabled(boolean jobArchiveEnabled) {
      this.jobArchiveEnabled = jobArchiveEnabled;
      return this;
    }

    public MaintenanceBuilder jobArchiveCron(String jobArchiveCron) {
      this.jobArchiveCron = requireText("jobArchiveCron", jobArchiveCron);
      return this;
    }

    public MaintenanceBuilder jobRetentionDays(long jobRetentionDays) {
      this.jobRetentionDays = atLeast("jobRetentionDays", jobRetentionDays, 0L);
      return this;
    }

    public MaintenanceBuilder jobArchiveBatchSize(int jobArchiveBatchSize) {
      this.jobArchiveBatchSize = atLeast("jobArchiveBatchSize", jobArchiveBatchSize, 1);
      return this;
    }

    /** Set to {@code true} to save lines from the default job logger. Defaults to {@code false}. */
    public MaintenanceBuilder logSaveEnabled(boolean enabled) {
      logSaveEnabled = enabled;
      return this;
    }

    /**
     * Sets the lowest level to save. Accepts TRACE, DEBUG, INFO, WARN or ERROR in any case.
     * Defaults to INFO.
     */
    public MaintenanceBuilder logMinLevel(String level) {
      logMinLevel = level;
      return this;
    }

    public MaintenanceBuilder logPurgeEnabled(boolean logPurgeEnabled) {
      this.logPurgeEnabled = logPurgeEnabled;
      return this;
    }

    public MaintenanceBuilder logPurgeCron(String logPurgeCron) {
      this.logPurgeCron = requireText("logPurgeCron", logPurgeCron);
      return this;
    }

    public MaintenanceBuilder logRetentionDays(long logRetentionDays) {
      this.logRetentionDays = atLeast("logRetentionDays", logRetentionDays, 0L);
      return this;
    }

    private MaintenanceOptions build() {
      return new MaintenanceOptions(
          dlqPurgeEnabled,
          dlqPurgeCron,
          dlqPurgeDays,
          jobArchiveEnabled,
          jobArchiveCron,
          jobRetentionDays,
          jobArchiveBatchSize,
          logSaveEnabled,
          logMinLevel,
          logPurgeEnabled,
          logPurgeCron,
          logRetentionDays,
          batchRecoveryIntervalSeconds,
          batchRecoveryLeaseTtlSeconds,
          batchFoldTimeout,
          batchMaxPartitions,
          batchPartitionGrace);
    }
  }

  public static final class SchemaBuilder {
    private boolean autoMigrate;
    private String migrationDialect = "";
    private String migrationPrefix = "";

    private SchemaBuilder() {}

    public SchemaBuilder autoMigrate(boolean autoMigrate) {
      this.autoMigrate = autoMigrate;
      return this;
    }

    public SchemaBuilder migrationDialect(String migrationDialect) {
      this.migrationDialect = migrationDialect == null ? "" : migrationDialect.trim();
      return this;
    }

    public SchemaBuilder migrationPrefix(String migrationPrefix) {
      this.migrationPrefix = migrationPrefix == null ? "" : migrationPrefix.trim();
      return this;
    }

    private SchemaOptions build() {
      return new SchemaOptions(autoMigrate, migrationDialect, migrationPrefix);
    }
  }

  public static final class PayloadBuilder {
    private int maxPayloadKb = 100;
    private long maxResultBytes = 65536L;

    private PayloadBuilder() {}

    /**
     * Sets the maximum UTF-8 size of each serialized job payload in 1024-byte units. The active
     * {@code PayloadSerializer} output is measured before encryption framing or store overhead.
     */
    public PayloadBuilder maxPayloadKb(int maxPayloadKb) {
      this.maxPayloadKb = atLeast("maxPayloadKb", maxPayloadKb, 1);
      return this;
    }

    public PayloadBuilder maxResultBytes(long maxResultBytes) {
      this.maxResultBytes = atLeast("maxResultBytes", maxResultBytes, 0L);
      return this;
    }

    private PayloadOptions build() {
      return new PayloadOptions(maxPayloadKb, maxResultBytes);
    }
  }

  public static final class SecurityBuilder {
    private boolean allowEmptyClassPolicy;
    private boolean redactEmails = true;
    private boolean maskPayloads;

    private SecurityBuilder() {}

    public SecurityBuilder allowEmptyClassPolicy(boolean allowEmptyClassPolicy) {
      this.allowEmptyClassPolicy = allowEmptyClassPolicy;
      return this;
    }

    public SecurityBuilder redactEmails(boolean redactEmails) {
      this.redactEmails = redactEmails;
      return this;
    }

    /**
     * Masks sensitive fields in structured payloads returned from a read API — the {@code params}
     * map and trace context on a job detail, plus the serialized job result — when {@code true};
     * {@code false} (default) leaves them unmasked. Map masking is key-based and result masking
     * walks the serialized JSON; free-text fields such as {@code lastError} are not masked. The
     * durable store payload is never affected.
     */
    public SecurityBuilder maskPayloads(boolean maskPayloads) {
      this.maskPayloads = maskPayloads;
      return this;
    }

    private SecurityOptions build() {
      return new SecurityOptions(allowEmptyClassPolicy, redactEmails, maskPayloads);
    }
  }

  public static final class StoreBuilder {
    private IsolationCheckMode isolationCheckMode = IsolationCheckMode.FAIL;
    private int priorityBoostIntervalMinutes = 15;
    private boolean mariadbSnapshotIsolationHint = true;

    private StoreBuilder() {}

    public StoreBuilder isolationCheckMode(IsolationCheckMode isolationCheckMode) {
      this.isolationCheckMode =
          Objects.requireNonNull(isolationCheckMode, "isolationCheckMode must not be null");
      return this;
    }

    public StoreBuilder priorityBoostIntervalMinutes(int priorityBoostIntervalMinutes) {
      this.priorityBoostIntervalMinutes =
          atLeast("priorityBoostIntervalMinutes", priorityBoostIntervalMinutes, 0);
      return this;
    }

    /**
     * Sets whether Ratchet runs its own statements with MariaDB's {@code innodb_snapshot_isolation}
     * check off. Defaults to {@code true}. The store adds the hint only when the server has the
     * variable, and MySQL ignores this setting.
     *
     * <p>With {@code false}, Ratchet's statements keep the server setting. MariaDB 11.6.2 and later
     * turn the check on by default, so a Ratchet statement that locks or changes a row that another
     * transaction changed after this transaction's first read then fails with error 1020. Ratchet
     * reports that error as {@code RatchetTransientStoreException}, and the transaction can only
     * roll back.
     *
     * @param enabled {@code false} to keep the server setting for Ratchet's statements
     * @return this builder
     */
    public StoreBuilder mariadbSnapshotIsolationHint(boolean enabled) {
      mariadbSnapshotIsolationHint = enabled;
      return this;
    }

    private StoreOptions build() {
      return new StoreOptions(
          isolationCheckMode, priorityBoostIntervalMinutes, mariadbSnapshotIsolationHint);
    }
  }

  @Incubating
  public static final class CircuitBreakerBuilder {
    private final Map<CircuitBreakerProfile, CircuitBreakerProfileBuilder> profiles =
        defaultCircuitBreakerProfiles();
    private boolean enabled = true;

    private CircuitBreakerBuilder() {}

    public CircuitBreakerBuilder enabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    public CircuitBreakerBuilder profile(
        CircuitBreakerProfile profile, Consumer<CircuitBreakerProfileBuilder> customizer) {
      CircuitBreakerProfileBuilder builder =
          profiles.computeIfAbsent(
              Objects.requireNonNull(profile, "profile must not be null"),
              ignored -> new CircuitBreakerProfileBuilder());
      customizer.accept(builder);
      return this;
    }

    private CircuitBreakerOptions build() {
      Map<CircuitBreakerProfile, CircuitBreakerProfileOptions> built =
          new EnumMap<>(CircuitBreakerProfile.class);
      for (Map.Entry<CircuitBreakerProfile, CircuitBreakerProfileBuilder> entry :
          profiles.entrySet()) {
        built.put(entry.getKey(), entry.getValue().build());
      }
      return new CircuitBreakerOptions(enabled, built);
    }
  }

  @Incubating
  public static final class CircuitBreakerProfileBuilder {
    private float failureRateThreshold = 50.0f;
    private int slidingWindowSize = 100;
    private long waitDurationMs = 30000L;
    private int permittedCallsInHalfOpen = 3;
    private int minimumCalls = 5;

    private CircuitBreakerProfileBuilder() {}

    public CircuitBreakerProfileBuilder failureRateThreshold(float failureRateThreshold) {
      if (!Float.isFinite(failureRateThreshold)
          || failureRateThreshold < 0.0f
          || failureRateThreshold > 100.0f) {
        throw new IllegalArgumentException(
            "failureRateThreshold must be a finite value between 0 and 100");
      }
      this.failureRateThreshold = failureRateThreshold;
      return this;
    }

    public CircuitBreakerProfileBuilder slidingWindowSize(int slidingWindowSize) {
      this.slidingWindowSize = atLeast("slidingWindowSize", slidingWindowSize, 1);
      return this;
    }

    public CircuitBreakerProfileBuilder waitDurationMs(long waitDurationMs) {
      this.waitDurationMs = atLeast("waitDurationMs", waitDurationMs, 0L);
      return this;
    }

    public CircuitBreakerProfileBuilder permittedCallsInHalfOpen(int permittedCallsInHalfOpen) {
      this.permittedCallsInHalfOpen =
          atLeast("permittedCallsInHalfOpen", permittedCallsInHalfOpen, 1);
      return this;
    }

    public CircuitBreakerProfileBuilder minimumCalls(int minimumCalls) {
      this.minimumCalls = atLeast("minimumCalls", minimumCalls, 1);
      return this;
    }

    private CircuitBreakerProfileOptions build() {
      return new CircuitBreakerProfileOptions(
          failureRateThreshold,
          slidingWindowSize,
          waitDurationMs,
          permittedCallsInHalfOpen,
          minimumCalls);
    }
  }

  @Incubating
  public static final class EncryptionBuilder {
    private boolean enabled;
    private String writeAlgorithm;

    private EncryptionBuilder() {}

    /**
     * Enables or disables payload encryption for the whole deployment. Defaults to disabled, which
     * leaves stored data byte-identical to a deployment with no encryption configured.
     */
    public EncryptionBuilder enabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    /**
     * Names the algorithm id new writes use when more than one {@link
     * run.ratchet.spi.PayloadEncryption} engine is installed (the algorithm-rotation seam). Leave
     * unset when a single engine is installed — that engine is used for writes.
     */
    public EncryptionBuilder writeAlgorithm(String writeAlgorithm) {
      this.writeAlgorithm = writeAlgorithm;
      return this;
    }

    private EncryptionOptions build() {
      return new EncryptionOptions(enabled, writeAlgorithm);
    }
  }
}
