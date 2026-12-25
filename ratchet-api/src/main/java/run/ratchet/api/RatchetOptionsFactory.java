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

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Logger;
import run.ratchet.api.internal.DefaultRatchetConfig;
import run.ratchet.api.internal.EnvironmentRatchetConfigSource;
import run.ratchet.api.internal.MicroProfileRatchetConfigSource;
import run.ratchet.api.internal.RatchetConfigKeys;
import run.ratchet.spi.CallerPrincipalResolver;
import run.ratchet.spi.RatchetConfigKey;
import run.ratchet.spi.RatchetConfigSource;

/** Builds immutable {@link RatchetOptions} from typed configuration keys. */
public final class RatchetOptionsFactory {

  private static final Logger LOG = Logger.getLogger(RatchetOptionsFactory.class.getName());

  private RatchetOptionsFactory() {}

  static RatchetOptions from(DefaultRatchetConfig config) {
    return builderFrom(config).build();
  }

  static RatchetOptions.Builder builderFrom(DefaultRatchetConfig config) {
    if (config
        .raw(
            RatchetConfigKey.bool(
                "ratchet.worker.use-virtual-threads", "RATCHET_WORKER_USE_VIRTUAL_THREADS", false))
        .isPresent()) {
      LOG.warning(
          "ratchet.worker.use-virtual-threads (RATCHET_WORKER_USE_VIRTUAL_THREADS) is retired and"
              + " ignored; use ratchet.worker.default-threading-mode"
              + " (RATCHET_WORKER_DEFAULT_THREADING_MODE) instead.");
    }
    return RatchetOptions.builder()
        .shutdownTimeout(config.get(RatchetConfigKeys.SHUTDOWN_TIMEOUT))
        .polling(
            polling ->
                polling
                    .batchSize(config.get(RatchetConfigKeys.POLLER_BATCH_SIZE))
                    .burstDelayMs(config.get(RatchetConfigKeys.POLLER_BURST_DELAY_MS))
                    .minDelayMs(config.get(RatchetConfigKeys.POLLER_MIN_DELAY_MS))
                    .maxDelayMs(config.get(RatchetConfigKeys.POLLER_MAX_DELAY_MS))
                    .deepIdleDelayMs(config.get(RatchetConfigKeys.POLLER_DEEP_IDLE_DELAY_MS))
                    .deepIdleThresholdMs(
                        config.get(RatchetConfigKeys.POLLER_DEEP_IDLE_THRESHOLD_MS))
                    .idleThreshold(config.get(RatchetConfigKeys.POLLER_IDLE_THRESHOLD))
                    .claimHeadroomFactor(
                        config.get(RatchetConfigKeys.POLLER_CLAIM_HEADROOM_FACTOR)))
        .execution(execution -> configureExecution(config, execution))
        .node(
            node -> {
              config
                  .raw(RatchetConfigKeys.NODE_ID)
                  .filter(raw -> !raw.isBlank())
                  .ifPresent(node::nodeId);
              node.heartbeatIntervalSeconds(
                      config.get(RatchetConfigKeys.NODE_HEARTBEAT_INTERVAL_SECONDS))
                  .orphanGraceSeconds(config.get(RatchetConfigKeys.NODE_ORPHAN_GRACE_SECONDS))
                  .maxCrashRedeliveries(config.get(RatchetConfigKeys.NODE_MAX_CRASH_REDELIVERIES))
                  .orphanScanIntervalSeconds(
                      config.get(RatchetConfigKeys.ORPHAN_SCAN_INTERVAL_SECONDS))
                  .orphanRecoveryLeaseTtlSeconds(
                      config.get(RatchetConfigKeys.ORPHAN_RECOVERY_LEASE_TTL_SECONDS))
                  .dynamicHeartbeatEnabled(config.get(RatchetConfigKeys.DYNAMIC_HEARTBEAT_ENABLED));
            })
        .recurring(
            recurring ->
                recurring
                    .batchLimit(config.get(RatchetConfigKeys.RECURRING_BATCH_LIMIT))
                    .pollMs(config.get(RatchetConfigKeys.RECURRING_POLL_MS))
                    .maxPollMs(config.get(RatchetConfigKeys.RECURRING_MAX_POLL_MS))
                    .deleteUndeclaredOnStartup(
                        config.get(RatchetConfigKeys.RECURRING_DELETE_UNDECLARED_ON_STARTUP))
                    .convergenceWindowSeconds(
                        config.get(RatchetConfigKeys.RECURRING_CONVERGENCE_WINDOW_SECONDS))
                    .leaseTtlSeconds(config.get(RatchetConfigKeys.RECURRING_LEASE_TTL_SECONDS)))
        .retryBuffer(
            retryBuffer ->
                retryBuffer.drainIntervalMs(
                    config.get(RatchetConfigKeys.RETRY_BUFFER_DRAIN_INTERVAL_MS)))
        .timeout(
            timeout ->
                timeout
                    .softTimeoutPercent(config.get(RatchetConfigKeys.SOFT_TIMEOUT_PERCENT))
                    .defaultSlaSeconds(config.get(RatchetConfigKeys.WORKER_DEFAULT_SLA))
                    .signalTimeoutBatchSize(config.get(RatchetConfigKeys.SIGNAL_TIMEOUT_BATCH_SIZE))
                    .cancellationGraceSeconds(
                        config.get(RatchetConfigKeys.CANCELLATION_GRACE_SECONDS))
                    .signalTimeoutLeaseTtlSeconds(
                        config.get(RatchetConfigKeys.SIGNAL_TIMEOUT_LEASE_TTL_SECONDS)))
        .events(events -> events.durable(config.get(RatchetConfigKeys.EVENTS_DURABLE)))
        .maintenance(
            maintenance ->
                maintenance
                    .dlqPurgeEnabled(config.get(RatchetConfigKeys.DLQ_PURGE_ENABLED))
                    .dlqPurgeCron(config.get(RatchetConfigKeys.DLQ_PURGE_CRON))
                    .dlqPurgeDays(config.get(RatchetConfigKeys.DLQ_PURGE_DAYS))
                    .jobArchiveEnabled(config.get(RatchetConfigKeys.JOB_ARCHIVE_ENABLED))
                    .jobArchiveCron(config.get(RatchetConfigKeys.JOB_ARCHIVE_CRON))
                    .jobRetentionDays(config.get(RatchetConfigKeys.JOB_RETENTION_DAYS))
                    .jobArchiveBatchSize(config.get(RatchetConfigKeys.JOB_ARCHIVE_BATCH_SIZE))
                    .logSaveEnabled(config.get(RatchetConfigKeys.LOG_SAVE_ENABLED))
                    .logMinLevel(config.get(RatchetConfigKeys.LOG_MIN_LEVEL))
                    .logPurgeEnabled(config.get(RatchetConfigKeys.LOG_PURGE_ENABLED))
                    .logPurgeCron(config.get(RatchetConfigKeys.LOG_PURGE_CRON))
                    .logRetentionDays(config.get(RatchetConfigKeys.LOG_RETENTION_DAYS))
                    .batchRecoveryLeaseTtlSeconds(
                        config.get(RatchetConfigKeys.BATCH_RECOVERY_LEASE_TTL_SECONDS))
                    .batchRecoveryIntervalSeconds(
                        config.get(RatchetConfigKeys.BATCH_RECOVERY_INTERVAL_SECONDS))
                    .batchFoldTimeout(config.get(RatchetConfigKeys.BATCH_FOLD_TIMEOUT))
                    .batchMaxPartitions(config.get(RatchetConfigKeys.BATCH_MAX_PARTITIONS))
                    .batchPartitionGrace(config.get(RatchetConfigKeys.BATCH_PARTITION_GRACE)))
        .schema(
            schema ->
                schema
                    .autoMigrate(config.get(RatchetConfigKeys.SCHEMA_AUTO_MIGRATE))
                    .migrationDialect(config.get(RatchetConfigKeys.SCHEMA_MIGRATION_DIALECT))
                    .migrationPrefix(config.get(RatchetConfigKeys.SCHEMA_MIGRATION_PREFIX)))
        .payload(
            payload ->
                payload
                    .maxPayloadKb(config.get(RatchetConfigKeys.MAX_PAYLOAD_KB))
                    .maxResultBytes(config.get(RatchetConfigKeys.MAX_RESULT_BYTES)))
        .security(
            security ->
                security
                    .allowEmptyClassPolicy(config.get(RatchetConfigKeys.ALLOW_EMPTY_CLASS_POLICY))
                    .redactEmails(config.get(RatchetConfigKeys.REDACT_EMAILS))
                    .maskPayloads(config.get(RatchetConfigKeys.MASK_PAYLOADS)))
        .store(
            store ->
                store
                    .isolationCheckMode(config.get(RatchetConfigKeys.ISOLATION_CHECK_MODE))
                    .priorityBoostIntervalMinutes(
                        config.get(RatchetConfigKeys.PRIORITY_BOOST_INTERVAL_MINUTES))
                    .mariadbSnapshotIsolationHint(
                        config.get(RatchetConfigKeys.MARIADB_SNAPSHOT_ISOLATION_HINT)))
        .circuitBreaker(
            circuitBreaker -> {
              circuitBreaker.enabled(config.get(RatchetConfigKeys.CIRCUIT_BREAKER_ENABLED));
              for (CircuitBreakerProfile profile : CircuitBreakerProfile.values()) {
                configureCircuitBreakerProfile(config, circuitBreaker, profile);
              }
            });
  }

  /**
   * Builds {@link RatchetOptions} by reading the ambient configuration chain (MicroProfile Config
   * when present, then environment variables), optionally overlaid with caller-supplied {@link
   * RatchetConfigSource} instances.
   *
   * <p>Intended for use inside a CDI producer method:
   *
   * <pre>{@code
   * @Produces
   * @ApplicationScoped
   * public RatchetOptions ratchetOptions() {
   *   return RatchetOptionsFactory.fromEnvironment();
   * }
   * }</pre>
   *
   * <p>Calling with no arguments reads exclusively from MicroProfile Config and environment
   * variables, applying compiled-in defaults for keys absent from those sources. Caller-supplied
   * sources take precedence over the ambient chain.
   *
   * <p>The surrounding producer method should be {@code @ApplicationScoped} so sources are read
   * once at bootstrap rather than on every injection.
   *
   * @param additional optional overlay sources consulted before MicroProfile Config / env vars;
   *     null elements are ignored
   * @return the fully-populated, immutable {@link RatchetOptions}
   */
  @Incubating
  public static RatchetOptions fromEnvironment(RatchetConfigSource... additional) {
    return builderFromEnvironment(additional).build();
  }

  /**
   * Returns a fully seeded {@link RatchetOptions.Builder} by reading the ambient configuration
   * chain (MicroProfile Config when present, then environment variables), optionally overlaid with
   * caller-supplied {@link RatchetConfigSource} instances.
   *
   * <p>Intended for use inside a CDI producer method when typed bootstrap overrides are required:
   *
   * <pre>{@code
   * @Produces
   * @ApplicationScoped
   * public RatchetOptions ratchetOptions() {
   *   return RatchetOptionsFactory.builderFromEnvironment()
   *       .schema(s -> s.autoMigrate(false))
   *       .store(s -> s.isolationCheckMode(RatchetOptions.IsolationCheckMode.WARN))
   *       .execution(e -> e.jobExecutorJndi("java:jboss/ee/concurrency/executor/default")
   *           .scheduledExecutorJndi("java:jboss/ee/concurrency/scheduler/default"))
   *       .build();
   * }
   * }</pre>
   *
   * <p>Calling with no arguments reads exclusively from MicroProfile Config and environment
   * variables, applying compiled-in defaults for keys absent from those sources. Caller-supplied
   * sources take precedence over the ambient chain.
   *
   * <p>The returned builder is fully seeded from that source chain. Subsequent typed setters
   * override values read from environment variables and MicroProfile Config. The builder is mutable
   * and intended for single-threaded customization during bootstrap. It also provides the natural
   * pre-build point for attaching a caller-principal resolver via {@link
   * RatchetOptions.Builder#callerPrincipalResolver(CallerPrincipalResolver)}.
   *
   * <p>The surrounding producer method should be {@code @ApplicationScoped} so sources are read
   * once at bootstrap rather than on every injection.
   *
   * @param additional optional overlay sources consulted before MicroProfile Config / env vars;
   *     null elements are ignored
   * @return a fully seeded, mutable {@link RatchetOptions.Builder}
   */
  @Incubating
  public static RatchetOptions.Builder builderFromEnvironment(RatchetConfigSource... additional) {
    List<RatchetConfigSource> sources = new ArrayList<>();
    if (additional != null) {
      for (RatchetConfigSource source : additional) {
        if (source != null) {
          sources.add(source);
        }
      }
    }
    MicroProfileRatchetConfigSource.create().ifPresent(sources::add);
    sources.add(new EnvironmentRatchetConfigSource());
    return builderFrom(new DefaultRatchetConfig(sources));
  }

  private static void configureExecution(
      DefaultRatchetConfig config, RatchetOptions.ExecutionBuilder execution) {
    execution
        .defaultThreadingMode(config.get(RatchetConfigKeys.WORKER_DEFAULT_THREADING_MODE))
        .jobExecutorJndi(config.get(RatchetConfigKeys.WORKER_JOB_EXECUTOR_JNDI))
        .scheduledExecutorJndi(config.get(RatchetConfigKeys.WORKER_SCHEDULED_EXECUTOR_JNDI))
        .threadFactoryJndi(config.get(RatchetConfigKeys.WORKER_THREAD_FACTORY_JNDI))
        .releaseThreads(config.get(RatchetConfigKeys.WORKER_RELEASE_THREADS))
        .virtualExecutorJndi(config.get(RatchetConfigKeys.WORKER_VIRTUAL_EXECUTOR_JNDI))
        .virtualCounterAccounting(config.get(RatchetConfigKeys.WORKER_VIRTUAL_COUNTER_ACCOUNTING))
        .checkpointFlushIntervalMs(config.get(RatchetConfigKeys.CHECKPOINT_FLUSH_INTERVAL_MS))
        .progressFlushIntervalMs(config.get(RatchetConfigKeys.PROGRESS_FLUSH_INTERVAL_MS))
        .maxContinuations(config.get(RatchetConfigKeys.MAX_CONTINUATIONS))
        .missingTargetGraceSeconds(config.get(RatchetConfigKeys.MISSING_TARGET_GRACE_SECONDS))
        .queueSize(config.get(RatchetConfigKeys.THREAD_POOL_QUEUE_SIZE))
        .maxConcurrency("SINGLE", config.get(RatchetConfigKeys.THREAD_POOL_SIZE_SINGLE))
        .maxConcurrency("RECURRING", config.get(RatchetConfigKeys.THREAD_POOL_SIZE_RECURRING))
        .maxConcurrency("BATCH_CHILD", config.get(RatchetConfigKeys.THREAD_POOL_SIZE_BATCH_CHILD))
        .maxConcurrency("BATCH_PARENT", config.get(RatchetConfigKeys.THREAD_POOL_SIZE_BATCH_PARENT))
        .maxConcurrency("CHAIN_STEP", config.get(RatchetConfigKeys.THREAD_POOL_SIZE_CHAIN))
        .maxConcurrency(
            "WORKFLOW_BRANCH", config.get(RatchetConfigKeys.THREAD_POOL_SIZE_WORKFLOW_BRANCH))
        .maxConcurrency(
            "WORKFLOW_JOIN", config.get(RatchetConfigKeys.THREAD_POOL_SIZE_WORKFLOW_JOIN));

    for (String type :
        new String[] {
          "SINGLE",
          "RECURRING",
          "BATCH_CHILD",
          "BATCH_PARENT",
          "CHAIN_STEP",
          "WORKFLOW_BRANCH",
          "WORKFLOW_JOIN"
        }) {
      int virtualThreadLimit = config.get(RatchetConfigKeys.virtualThreadLimit(type));
      if (virtualThreadLimit > 0) {
        execution.virtualThreadLimit(type, virtualThreadLimit);
      }
      int rateLimit = config.get(RatchetConfigKeys.rateLimitPerMinute(type));
      if (rateLimit > 0) {
        execution.rateLimitPerMinute(type, rateLimit);
      }
    }
  }

  private static void configureCircuitBreakerProfile(
      DefaultRatchetConfig config,
      RatchetOptions.CircuitBreakerBuilder circuitBreaker,
      CircuitBreakerProfile profile) {
    RatchetOptions.CircuitBreakerProfileOptions defaults =
        RatchetOptions.defaults().circuitBreaker().profile(profile);
    String profileName = profile.name();
    circuitBreaker.profile(
        profile,
        builder ->
            builder
                .failureRateThreshold(
                    config.get(
                        RatchetConfigKeys.circuitBreakerFailureRate(
                            profileName, defaults.failureRateThreshold())))
                .slidingWindowSize(
                    config.get(
                        RatchetConfigKeys.circuitBreakerWindowSize(
                            profileName, defaults.slidingWindowSize())))
                .waitDurationMs(waitDurationMs(config, profileName, defaults.waitDurationMs()))
                .permittedCallsInHalfOpen(
                    config.get(
                        RatchetConfigKeys.circuitBreakerHalfOpenCalls(
                            profileName, defaults.permittedCallsInHalfOpen())))
                .minimumCalls(
                    config.get(
                        RatchetConfigKeys.circuitBreakerMinimumCalls(
                            profileName, defaults.minimumCalls()))));
  }

  private static long waitDurationMs(
      DefaultRatchetConfig config, String profileName, long defaultValue) {
    RatchetConfigKey<Long> waitMs =
        RatchetConfigKeys.circuitBreakerWaitMs(profileName, defaultValue);
    return config.get(waitMs);
  }
}
