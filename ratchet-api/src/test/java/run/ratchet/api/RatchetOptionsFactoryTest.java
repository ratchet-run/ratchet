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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import run.ratchet.api.internal.DefaultRatchetConfig;
import run.ratchet.api.internal.RatchetConfigKeys;
import run.ratchet.spi.RatchetConfigSource;

class RatchetOptionsFactoryTest {
  @Test
  void shutdownTimeoutParsesBothConfigNamesAndDefaultsInvalidValues() {
    assertEquals(Duration.ofSeconds(30), optionsFrom().shutdownTimeout());
    assertEquals(
        Duration.ofMillis(1500),
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.lifecycle.shutdown-timeout", "PT1.5S"), Map.of()))
            .shutdownTimeout());
    assertEquals(
        Duration.ofSeconds(8),
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of(), Map.of("RATCHET_LIFECYCLE_SHUTDOWN_TIMEOUT", "PT8S")))
            .shutdownTimeout());

    for (String invalid : List.of("-PT1S", "30s", "PT2562048H")) {
      assertEquals(
          Duration.ofSeconds(30),
          optionsFrom(
                  new MapRatchetConfigSource(
                      Map.of("ratchet.lifecycle.shutdown-timeout", invalid), Map.of()))
              .shutdownTimeout());
    }
  }

  @Test
  void explicitZeroWinsBySourceOrderAndCanBeOverriddenWithBuilder() {
    var zero =
        new MapRatchetConfigSource(Map.of("ratchet.lifecycle.shutdown-timeout", "PT0S"), Map.of());
    var fallback =
        new MapRatchetConfigSource(Map.of(), Map.of("RATCHET_LIFECYCLE_SHUTDOWN_TIMEOUT", "PT9S"));

    assertEquals(
        Duration.ZERO, RatchetOptionsFactory.fromEnvironment(zero, fallback).shutdownTimeout());
    assertEquals(
        Duration.ofSeconds(9),
        RatchetOptionsFactory.fromEnvironment(fallback, zero).shutdownTimeout());
    assertEquals(
        Duration.ofSeconds(14),
        RatchetOptionsFactory.builderFromEnvironment(zero, fallback)
            .shutdownTimeout(Duration.ofSeconds(14))
            .build()
            .shutdownTimeout());
  }

  @Test
  void shutdownTimeoutSurvivesOptionsCopies() {
    var zero = RatchetOptions.builder().shutdownTimeout(Duration.ZERO).build();
    assertEquals(Duration.ofSeconds(30), RatchetOptions.defaults().shutdownTimeout());
    assertEquals(Duration.ZERO, zero.toBuilder().build().shutdownTimeout());
    assertEquals(
        Duration.ZERO, zero.withCallerPrincipalResolver(Optional::empty).shutdownTimeout());
    assertThrows(
        IllegalArgumentException.class,
        () -> RatchetOptions.builder().shutdownTimeout(Duration.ofSeconds(-1)));
    assertThrows(
        IllegalArgumentException.class, () -> RatchetOptions.builder().shutdownTimeout(null));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RatchetOptions.builder()
                .shutdownTimeout(Duration.ofNanos(Long.MAX_VALUE).plusNanos(1)));
    Duration max = Duration.ofNanos(Long.MAX_VALUE);
    assertEquals(max, RatchetOptions.builder().shutdownTimeout(max).build().shutdownTimeout());
  }

  @Test
  void nodeIdConfigPreservesEmptyDefaultAndRejectsSuppliedControls() {
    assertEquals(
        Optional.empty(),
        optionsFrom(new MapRatchetConfigSource(Map.of("ratchet.node.id", "\t"), Map.of()))
            .node()
            .explicitNodeId());
    for (String id : List.of("\tNode", "Node\n", "Old\tNode", "C1\u0085")) {
      assertThrows(
          IllegalArgumentException.class,
          () -> optionsFrom(new MapRatchetConfigSource(Map.of("ratchet.node.id", id), Map.of())));
      assertThrows(
          IllegalArgumentException.class,
          () -> optionsFrom(new MapRatchetConfigSource(Map.of(), Map.of("RATCHET_NODE_ID", id))));
    }
  }

  @Test
  void nodeIdLimitCountsStrippedUtf16Units() {
    String max = "🐈".repeat(32);
    var options =
        optionsFrom(
            new MapRatchetConfigSource(Map.of("ratchet.node.id", " " + max + " "), Map.of()));
    assertEquals(Optional.of(max), options.node().explicitNodeId());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            optionsFrom(
                new MapRatchetConfigSource(Map.of("ratchet.node.id", max + "x"), Map.of())));
  }

  @Test
  void releaseThreadsBindsPropertyAndEnvironmentAndDefaultsNonPositive() {
    assertEquals(
        2,
        optionsFrom(new MapRatchetConfigSource(Map.of(), Map.of())).execution().releaseThreads());
    assertEquals(
        3,
        optionsFrom(
                new MapRatchetConfigSource(Map.of("ratchet.worker.release-threads", "3"), Map.of()))
            .execution()
            .releaseThreads());
    assertEquals(
        4,
        optionsFrom(
                new MapRatchetConfigSource(Map.of(), Map.of("RATCHET_WORKER_RELEASE_THREADS", "4")))
            .execution()
            .releaseThreads());
    for (String size : List.of("0", "-1")) {
      assertEquals(
          2,
          optionsFrom(
                  new MapRatchetConfigSource(
                      Map.of("ratchet.worker.release-threads", size), Map.of()))
              .execution()
              .releaseThreads());
      assertEquals(
          2,
          optionsFrom(
                  new MapRatchetConfigSource(
                      Map.of(), Map.of("RATCHET_WORKER_RELEASE_THREADS", size)))
              .execution()
              .releaseThreads());
    }
  }

  @Test
  void durableEventsDefaultOffAndMapBothSources() {
    assertFalse(RatchetOptions.defaults().events().durable());
    assertTrue(
        optionsFrom(new MapRatchetConfigSource(Map.of("ratchet.events.durable", "true"), Map.of()))
            .events()
            .durable());
    assertTrue(
        optionsFrom(new MapRatchetConfigSource(Map.of(), Map.of("RATCHET_EVENTS_DURABLE", "true")))
            .events()
            .durable());
    RatchetOptions enabled = RatchetOptions.builder().events(e -> e.durable(true)).build();
    assertTrue(enabled.toBuilder().build().events().durable());
    assertTrue(enabled.withCallerPrincipalResolver(Optional::empty).events().durable());
  }

  @Test
  void checkpointFlushIntervalDefaultsBindsAndValidates() {
    assertEquals(1000L, RatchetOptions.defaults().execution().checkpointFlushIntervalMs());
    RatchetOptions options =
        RatchetOptions.builder()
            .execution(execution -> execution.checkpointFlushIntervalMs(250))
            .build();
    assertEquals(250L, options.execution().checkpointFlushIntervalMs());
    assertEquals(
        375L,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.execution.checkpoint-flush-interval-ms", "375"), Map.of()))
            .execution()
            .checkpointFlushIntervalMs());
    // An invalid configured value falls back to the default, like every other config key.
    assertEquals(
        1000L,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.execution.checkpoint-flush-interval-ms", "0"), Map.of()))
            .execution()
            .checkpointFlushIntervalMs());
    assertEquals(250L, options.toBuilder().build().execution().checkpointFlushIntervalMs());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RatchetOptions.builder()
                .execution(execution -> execution.checkpointFlushIntervalMs(0)));
  }

  @Test
  void progressFlushIntervalDefaultsBindsAndValidates() {
    assertEquals(10000L, RatchetOptions.defaults().execution().progressFlushIntervalMs());
    RatchetOptions options =
        RatchetOptions.builder()
            .execution(execution -> execution.progressFlushIntervalMs(250))
            .build();
    assertEquals(250L, options.execution().progressFlushIntervalMs());
    assertEquals(
        375L,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.execution.progress-flush-interval-ms", "375"), Map.of()))
            .execution()
            .progressFlushIntervalMs());
    // An invalid configured value falls back to the default, like every other config key.
    assertEquals(
        10000L,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.execution.progress-flush-interval-ms", "0"), Map.of()))
            .execution()
            .progressFlushIntervalMs());
    assertEquals(250L, options.toBuilder().build().execution().progressFlushIntervalMs());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RatchetOptions.builder().execution(execution -> execution.progressFlushIntervalMs(0)));
  }

  @Test
  void progressIntervalEnvironmentAndInvalidValues() {
    assertEquals(
        200L,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of(), Map.of("RATCHET_EXECUTION_PROGRESS_FLUSH_INTERVAL_MS", "200")))
            .execution()
            .progressFlushIntervalMs());
    for (String value : List.of("0", "-1", "invalid")) {
      assertEquals(
          10000L,
          optionsFrom(
                  new MapRatchetConfigSource(
                      Map.of("ratchet.execution.progress-flush-interval-ms", value), Map.of()))
              .execution()
              .progressFlushIntervalMs());
    }
  }

  @Test
  void maxContinuationsDefaultsBindsAndValidates() {
    assertEquals(1000, RatchetOptions.defaults().execution().maxContinuations());
    RatchetOptions options =
        RatchetOptions.builder().execution(execution -> execution.maxContinuations(250)).build();
    assertEquals(250, options.execution().maxContinuations());
    assertEquals(
        375,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.execution.max-continuations", "375"), Map.of()))
            .execution()
            .maxContinuations());
    // An invalid configured value falls back to the default, like every other config key.
    assertEquals(
        1000,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.execution.max-continuations", "0"), Map.of()))
            .execution()
            .maxContinuations());
    assertEquals(250, options.toBuilder().build().execution().maxContinuations());
    assertThrows(
        IllegalArgumentException.class,
        () -> RatchetOptions.builder().execution(execution -> execution.maxContinuations(0)));
  }

  @Test
  void missingTargetGraceDefaultsBindsAndValidates() {
    assertEquals(3600, RatchetOptions.defaults().execution().missingTargetGraceSeconds());
    RatchetOptions options =
        RatchetOptions.builder()
            .execution(execution -> execution.missingTargetGraceSeconds(90))
            .build();
    assertEquals(90, options.toBuilder().build().execution().missingTargetGraceSeconds());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RatchetOptions.builder()
                .execution(execution -> execution.missingTargetGraceSeconds(-1)));
    String property = "ratchet.execution.missing-target-grace-seconds";
    Map<String, Long> configured = Map.of("7200", 7200L, "0", 0L, "-1", 3600L, "invalid", 3600L);
    configured.forEach(
        (value, expected) ->
            assertEquals(
                expected,
                optionsFrom(new MapRatchetConfigSource(Map.of(property, value), Map.of()))
                    .execution()
                    .missingTargetGraceSeconds(),
                value));
    assertEquals(
        60,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of(), Map.of("RATCHET_EXECUTION_MISSING_TARGET_GRACE_SECONDS", "60")))
            .execution()
            .missingTargetGraceSeconds());
  }

  @Test
  void continuationLimitEnvironmentAndInvalidValues() {
    assertEquals(
        1,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.execution.max-continuations", "1"), Map.of()))
            .execution()
            .maxContinuations());
    assertEquals(
        200,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of(), Map.of("RATCHET_EXECUTION_MAX_CONTINUATIONS", "200")))
            .execution()
            .maxContinuations());
    for (String value : List.of("0", "-1", "invalid")) {
      assertEquals(
          1000,
          optionsFrom(
                  new MapRatchetConfigSource(
                      Map.of("ratchet.execution.max-continuations", value), Map.of()))
              .execution()
              .maxContinuations());
    }
  }

  @Test
  void mapsCrashBudgetPropertyAndEnvironment() {
    assertEquals(3, RatchetOptions.builder().build().node().maxCrashRedeliveries());
    assertEquals(
        0,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of(), Map.of("RATCHET_NODE_MAX_CRASH_REDELIVERIES", "0")))
            .node()
            .maxCrashRedeliveries());
    assertEquals(
        7,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.node.max-crash-redeliveries", "7"), Map.of()))
            .node()
            .maxCrashRedeliveries());
    RatchetOptions options =
        RatchetOptions.builder().node(node -> node.maxCrashRedeliveries(7)).build();
    assertEquals(7, options.toBuilder().build().node().maxCrashRedeliveries());
  }

  @Test
  void crashBudgetRejectsNegativeValues() {
    assertThrows(
        IllegalArgumentException.class,
        () -> RatchetOptions.builder().node(node -> node.maxCrashRedeliveries(-1)));
  }

  @Test
  void rejectsDefaultSlaAboveIntegerMaximumFromConfig() {
    String tooLarge = Long.toString(Integer.MAX_VALUE + 1L);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.timeout.default-sla-seconds", tooLarge), Map.of())));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            optionsFrom(
                new MapRatchetConfigSource(
                    Map.of(), Map.of("RATCHET_WORKER_DEFAULT_SLA", tooLarge))));
    assertEquals(
        (long) Integer.MAX_VALUE,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of(
                        "ratchet.timeout.default-sla-seconds", Integer.toString(Integer.MAX_VALUE)),
                    Map.of()))
            .timeout()
            .defaultSlaSeconds());
  }

  @Test
  void readsCancellationGracePropertyAndEnvironmentVariable() {
    assertEquals(
        0L,
        optionsFrom(new MapRatchetConfigSource(Map.of(), Map.of()))
            .timeout()
            .cancellationGraceSeconds());
    assertEquals(
        3L,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of("ratchet.timeout.cancellation-grace-seconds", "3"), Map.of()))
            .timeout()
            .cancellationGraceSeconds());
    assertEquals(
        4L,
        optionsFrom(
                new MapRatchetConfigSource(
                    Map.of(), Map.of("RATCHET_CANCELLATION_GRACE_SECONDS", "4")))
            .timeout()
            .cancellationGraceSeconds());
  }

  @Test
  void mapsOrphanScanIntervalSecondsEnvironment() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(), Map.of("RATCHET_NODE_ORPHAN_SCAN_INTERVAL_SECONDS", "7")));
    assertEquals(7L, options.node().orphanScanIntervalSeconds());
  }

  @Test
  void mapsOrphanScanIntervalSecondsSystemProperty() {
    String key = "ratchet.node.orphan-scan-interval-seconds";
    String previous = System.getProperty(key);
    try {
      System.setProperty(key, "7");
      RatchetOptions options =
          optionsFrom((property, environment) -> Optional.ofNullable(System.getProperty(property)));
      assertEquals(7L, options.node().orphanScanIntervalSeconds());
    } finally {
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  @Test
  void mapsOrphanRecoveryLeaseTtlSecondsEnvironment() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(), Map.of("RATCHET_NODE_ORPHAN_RECOVERY_LEASE_TTL_SECONDS", "7")));
    assertEquals(7L, options.node().orphanRecoveryLeaseTtlSeconds());
  }

  @Test
  void mapsOrphanRecoveryLeaseTtlSecondsSystemProperty() {
    String key = "ratchet.node.orphan-recovery-lease-ttl-seconds";
    String previous = System.getProperty(key);
    try {
      System.setProperty(key, "7");
      RatchetOptions options =
          optionsFrom((property, environment) -> Optional.ofNullable(System.getProperty(property)));
      assertEquals(7L, options.node().orphanRecoveryLeaseTtlSeconds());
    } finally {
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  @Test
  void mapsLeaseTtlSecondsEnvironment() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(), Map.of("RATCHET_RECURRING_LEASE_TTL_SECONDS", "7")));
    assertEquals(7L, options.recurring().leaseTtlSeconds());
  }

  @Test
  void mapsLeaseTtlSecondsSystemProperty() {
    String key = "ratchet.recurring.lease-ttl-seconds";
    String previous = System.getProperty(key);
    try {
      System.setProperty(key, "7");
      RatchetOptions options =
          optionsFrom((property, environment) -> Optional.ofNullable(System.getProperty(property)));
      assertEquals(7L, options.recurring().leaseTtlSeconds());
    } finally {
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  @Test
  void mapsBatchRecoveryIntervalSecondsEnvironment() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(), Map.of("RATCHET_BATCH_RECOVERY_INTERVAL_SECONDS", "7")));
    assertEquals(7L, options.maintenance().batchRecoveryIntervalSeconds());
  }

  @Test
  void mapsBatchRecoveryIntervalSecondsSystemProperty() {
    String key = "ratchet.batch.recovery-interval-seconds";
    String previous = System.getProperty(key);
    try {
      System.setProperty(key, "7");
      RatchetOptions options =
          optionsFrom((property, environment) -> Optional.ofNullable(System.getProperty(property)));
      assertEquals(7L, options.maintenance().batchRecoveryIntervalSeconds());
    } finally {
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  @Test
  void mapsBatchRecoveryLeaseTtlSecondsEnvironment() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(), Map.of("RATCHET_BATCH_RECOVERY_LEASE_TTL_SECONDS", "7")));
    assertEquals(7L, options.maintenance().batchRecoveryLeaseTtlSeconds());
  }

  @Test
  void mapsBatchRecoveryLeaseTtlSecondsSystemProperty() {
    String key = "ratchet.batch.recovery-lease-ttl-seconds";
    String previous = System.getProperty(key);
    try {
      System.setProperty(key, "7");
      RatchetOptions options =
          optionsFrom((property, environment) -> Optional.ofNullable(System.getProperty(property)));
      assertEquals(7L, options.maintenance().batchRecoveryLeaseTtlSeconds());
    } finally {
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  @Test
  void mapsSignalTimeoutLeaseTtlSecondsEnvironment() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(), Map.of("RATCHET_SIGNAL_TIMEOUT_LEASE_TTL_SECONDS", "7")));
    assertEquals(7L, options.timeout().signalTimeoutLeaseTtlSeconds());
  }

  @Test
  void mapsSignalTimeoutLeaseTtlSecondsSystemProperty() {
    String key = "ratchet.timeout.signal-timeout-lease-ttl-seconds";
    String previous = System.getProperty(key);
    try {
      System.setProperty(key, "7");
      RatchetOptions options =
          optionsFrom((property, environment) -> Optional.ofNullable(System.getProperty(property)));
      assertEquals(7L, options.timeout().signalTimeoutLeaseTtlSeconds());
    } finally {
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  @Test
  void retiredVirtualThreadPropertyAndEnvironmentVariableWarn() {
    var messages = new ArrayList<String>();
    var logger = Logger.getLogger(RatchetOptionsFactory.class.getName());
    var handler =
        new Handler() {
          public void publish(LogRecord record) {
            messages.add(record.getMessage());
          }

          public void flush() {}

          public void close() {}
        };
    logger.addHandler(handler);
    try {
      optionsFrom(new MapRatchetConfigSource(Map.of(), Map.of()));
      assertTrue(messages.isEmpty());
      optionsFrom(
          new MapRatchetConfigSource(
              Map.of("ratchet.worker.use-virtual-threads", "false"), Map.of()));
      optionsFrom(
          new MapRatchetConfigSource(
              Map.of(), Map.of("RATCHET_WORKER_USE_VIRTUAL_THREADS", "true")));
      assertEquals(2, messages.size());
      assertTrue(
          messages.stream()
              .allMatch(message -> message.contains("ratchet.worker.default-threading-mode")));
    } finally {
      logger.removeHandler(handler);
    }
  }

  @Test
  void removedInertKeysAreAbsentFromCatalogAndFactoryLookup() {
    Set<String> declaredKeyFields =
        Arrays.stream(RatchetConfigKeys.class.getFields())
            .map(field -> field.getName())
            .collect(Collectors.toUnmodifiableSet());
    Set<String> propertiesRead = new HashSet<>();
    Set<String> environmentVariablesRead = new HashSet<>();

    optionsFrom(
        (propertyName, environmentVariable) -> {
          propertiesRead.add(propertyName);
          environmentVariablesRead.add(environmentVariable);
          return Optional.empty();
        });

    assertTrue(
        Set.of(
                "NOTIFICATIONS_ENABLED",
                "DLQ_ALERT_CHANNEL",
                "TIMEOUT_ALERT_CHANNEL",
                "METRICS_CLUSTERING")
            .stream()
            .noneMatch(declaredKeyFields::contains));
    assertTrue(
        Set.of(
                "ratchet.notifications.enabled",
                "ratchet.notifications.dlq-alert-channel",
                "ratchet.notifications.timeout-alert-channel",
                "ratchet.metrics.clustering")
            .stream()
            .noneMatch(propertiesRead::contains));
    assertTrue(
        Set.of(
                "RATCHET_NOTIFICATIONS_ENABLED",
                "RATCHET_DLQ_ALERT_CHANNEL",
                "RATCHET_TIMEOUT_ALERT_CHANNEL",
                "RATCHET_METRICS_CLUSTERING")
            .stream()
            .noneMatch(environmentVariablesRead::contains));
  }

  @Test
  void usesEnvironmentVariableNameBeforePropertyNameWithinSource() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of("ratchet.poller.batch-size", "456"),
                Map.of("RATCHET_POLLER_BATCH_SIZE", "123")));

    assertEquals(123, options.polling().batchSize());
  }

  @Test
  void mapsNodeOrphanScanIntervalSecondsEnvironmentVariable() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(), Map.of("RATCHET_NODE_ORPHAN_SCAN_INTERVAL_SECONDS", "17")));

    assertEquals(17L, options.node().orphanScanIntervalSeconds());
  }

  @Test
  void fallsBackToPropertyNameWhenEnvironmentVariableNameIsMissing() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of("ratchet.worker.default-threading-mode", "virtual"), Map.of()));

    assertEquals(RatchetOptions.ThreadingMode.VIRTUAL, options.execution().defaultThreadingMode());
  }

  @Test
  void usesFirstSourceThatReturnsValueBeforeLaterSources() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(Map.of("ratchet.poller.batch-size", "77"), Map.of()),
            new MapRatchetConfigSource(Map.of(), Map.of("RATCHET_POLLER_BATCH_SIZE", "123")));

    assertEquals(77, options.polling().batchSize());
  }

  @Test
  void preservesDefaultsWhenSourceChainHasNoValues() {
    RatchetOptions defaults = RatchetOptions.defaults();
    RatchetOptions options = optionsFrom((propertyName, environmentVariable) -> Optional.empty());

    assertMatchesDefaults(defaults, options);
  }

  @Test
  void fromEnvironmentTreatsNullAdditionalArrayAsNoOverlays() {
    RatchetOptions options = RatchetOptionsFactory.fromEnvironment((RatchetConfigSource[]) null);

    assertMatchesDefaults(RatchetOptions.defaults(), options);
  }

  @Test
  void builderFromEnvironmentTreatsNullAdditionalArrayAsNoOverlays() {
    RatchetOptions options =
        RatchetOptionsFactory.builderFromEnvironment((RatchetConfigSource[]) null).build();

    assertMatchesDefaults(RatchetOptions.defaults(), options);
  }

  @Test
  void typedOverridesWinOverEnvironmentSourcedValues() {
    RatchetOptions options =
        RatchetOptionsFactory.builderFrom(
                new DefaultRatchetConfig(
                    List.of(
                        new MapRatchetConfigSource(
                            Map.of(
                                "ratchet.schema.auto-migrate", "true",
                                "ratchet.isolation-check", "fail",
                                "ratchet.worker.job-executor-jndi", "java:env/concurrency/executor",
                                "ratchet.worker.scheduled-executor-jndi",
                                    "java:env/concurrency/scheduler",
                                "ratchet.poller.batch-size", "456"),
                            Map.of()))))
            .schema(schema -> schema.autoMigrate(false))
            .store(store -> store.isolationCheckMode(RatchetOptions.IsolationCheckMode.WARN))
            .execution(
                execution ->
                    execution
                        .jobExecutorJndi("java:jboss/ee/concurrency/executor/default")
                        .scheduledExecutorJndi("java:jboss/ee/concurrency/scheduler/default"))
            .build();

    assertFalse(options.schema().autoMigrate());
    assertEquals(RatchetOptions.IsolationCheckMode.WARN, options.store().isolationCheckMode());
    assertEquals(
        "java:jboss/ee/concurrency/executor/default", options.execution().jobExecutorJndi());
    assertEquals(
        "java:jboss/ee/concurrency/scheduler/default", options.execution().scheduledExecutorJndi());
    assertEquals(456, options.polling().batchSize());
  }

  @Test
  void builderFromSeedsBuilderFromSourceValues() {
    RatchetOptions options =
        RatchetOptionsFactory.builderFrom(
                new DefaultRatchetConfig(
                    List.of(
                        new MapRatchetConfigSource(
                            Map.of(
                                "ratchet.poller.batch-size", "73",
                                "ratchet.node.id", "seeded-node",
                                "ratchet.timeout.default-sla-seconds", "91",
                                "ratchet.security.mask-payloads", "true"),
                            Map.of()))))
            .build();

    assertEquals(73, options.polling().batchSize());
    assertEquals(Optional.of("seeded-node"), options.node().explicitNodeId());
    assertEquals(91L, options.timeout().defaultSlaSeconds());
    assertTrue(options.security().maskPayloads());
  }

  @Test
  void mapsRepresentativeConfigurationKeysAcrossOptionGroups() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.ofEntries(
                    Map.entry("ratchet.poller.burst-delay-ms", "11"),
                    Map.entry("ratchet.poller.min-delay-ms", "22"),
                    Map.entry("ratchet.poller.max-delay-ms", "33"),
                    Map.entry("ratchet.poller.deep-idle-delay-ms", "44"),
                    Map.entry("ratchet.poller.deep-idle-threshold-ms", "55"),
                    Map.entry("ratchet.poller.idle-threshold", "6"),
                    Map.entry("ratchet.poller.claim-headroom-factor", "7"),
                    Map.entry("ratchet.thread-pool.queue-size", "88"),
                    Map.entry("ratchet.thread-pool.size.workflow-join", "9"),
                    Map.entry("ratchet.virtual-thread-limit.workflow-join", "10"),
                    Map.entry("ratchet.rate-limit-per-minute.workflow-join", "11"),
                    Map.entry("ratchet.node.id", "node-a"),
                    Map.entry("ratchet.node.heartbeat-interval-seconds", "12"),
                    Map.entry("ratchet.node.orphan-grace-seconds", "36"),
                    Map.entry("ratchet.node.orphan-scan-interval-seconds", "14"),
                    Map.entry("ratchet.node.dynamic-heartbeat-enabled", "false"),
                    Map.entry("ratchet.recurring.batch-limit", "15"),
                    Map.entry("ratchet.recurring.poll-ms", "16"),
                    Map.entry("ratchet.recurring.max-poll-ms", "17"),
                    Map.entry("ratchet.recurring.delete-undeclared-on-startup", "true"),
                    Map.entry("ratchet.recurring.convergence-window-seconds", "19"),
                    Map.entry("ratchet.retry-buffer.drain-interval-ms", "200"),
                    Map.entry("ratchet.timeout.soft-timeout-percent", "42"),
                    Map.entry("ratchet.timeout.default-sla-seconds", "21"),
                    Map.entry("ratchet.dlq.purge-enabled", "false"),
                    Map.entry("ratchet.dlq.purge-cron", "0 0 3 * * ?"),
                    Map.entry("ratchet.dlq.purge-days", "22"),
                    Map.entry("ratchet.jobs.archive-enabled", "false"),
                    Map.entry("ratchet.jobs.archive-cron", "0 0 4 * * ?"),
                    Map.entry("ratchet.jobs.retention-days", "23"),
                    Map.entry("ratchet.jobs.archive-batch-size", "24"),
                    Map.entry("ratchet.logs.save-enabled", "true"),
                    Map.entry("ratchet.logs.min-level", "warn"),
                    Map.entry("ratchet.logs.purge-enabled", "false"),
                    Map.entry("ratchet.logs.purge-cron", "0 0 5 * * ?"),
                    Map.entry("ratchet.logs.retention-days", "25"),
                    Map.entry("ratchet.schema.auto-migrate", "true"),
                    Map.entry("ratchet.schema.migration-dialect", "postgresql"),
                    Map.entry("ratchet.schema.migration-prefix", "ddl/custom"),
                    Map.entry("ratchet.payload.max-payload-kb", "26"),
                    Map.entry("ratchet.jobs.max-result-bytes", "27"),
                    Map.entry("ratchet.security.redact-emails", "false"),
                    Map.entry("ratchet.priority-boost-interval-minutes", "28"),
                    Map.entry("ratchet.mariadb.snapshot-isolation-hint", "false"),
                    Map.entry("ratchet.circuit-breaker.enabled", "false"),
                    Map.entry("ratchet.circuit-breaker.default.window-size", "29"),
                    Map.entry("ratchet.circuit-breaker.default.half-open-calls", "30"),
                    Map.entry("ratchet.circuit-breaker.default.minimum-calls", "31")),
                Map.of()));

    assertEquals(11L, options.polling().burstDelayMs());
    assertEquals(22L, options.polling().minDelayMs());
    assertEquals(33L, options.polling().maxDelayMs());
    assertEquals(44L, options.polling().deepIdleDelayMs());
    assertEquals(55L, options.polling().deepIdleThresholdMs());
    assertEquals(6, options.polling().idleThreshold());
    assertEquals(7, options.polling().claimHeadroomFactor());
    assertEquals(88, options.execution().queueSize());
    assertEquals(9, options.execution().maxConcurrency("WORKFLOW_JOIN", 0));
    assertEquals(10, options.execution().virtualThreadLimit("WORKFLOW_JOIN", 0));
    assertEquals(11, options.execution().rateLimitPerMinute("WORKFLOW_JOIN"));
    assertEquals(Optional.of("node-a"), options.node().explicitNodeId());
    assertEquals(12L, options.node().heartbeatIntervalSeconds());
    assertEquals(36L, options.node().orphanGraceSeconds());
    assertEquals(14L, options.node().orphanScanIntervalSeconds());
    assertFalse(options.node().dynamicHeartbeatEnabled());
    assertEquals(15, options.recurring().batchLimit());
    assertEquals(16L, options.recurring().pollMs());
    assertEquals(17L, options.recurring().maxPollMs());
    assertTrue(options.recurring().deleteUndeclaredOnStartup());
    assertEquals(19L, options.recurring().convergenceWindowSeconds());
    assertEquals(200L, options.retryBuffer().drainIntervalMs());
    assertEquals(42, options.timeout().softTimeoutPercent());
    assertEquals(21L, options.timeout().defaultSlaSeconds());
    assertFalse(options.maintenance().dlqPurgeEnabled());
    assertEquals("0 0 3 * * ?", options.maintenance().dlqPurgeCron());
    assertEquals(22L, options.maintenance().dlqPurgeDays());
    assertFalse(options.maintenance().jobArchiveEnabled());
    assertEquals("0 0 4 * * ?", options.maintenance().jobArchiveCron());
    assertEquals(23L, options.maintenance().jobRetentionDays());
    assertEquals(24, options.maintenance().jobArchiveBatchSize());
    assertTrue(options.maintenance().logSaveEnabled());
    assertEquals("WARN", options.maintenance().logMinLevel());
    assertFalse(options.maintenance().logPurgeEnabled());
    assertEquals("0 0 5 * * ?", options.maintenance().logPurgeCron());
    assertEquals(25L, options.maintenance().logRetentionDays());
    assertTrue(options.schema().autoMigrate());
    assertEquals("postgresql", options.schema().migrationDialect());
    assertEquals("ddl/custom", options.schema().migrationPrefix());
    assertEquals(26, options.payload().maxPayloadKb());
    assertEquals(27L, options.payload().maxResultBytes());
    assertFalse(options.security().redactEmails());
    assertEquals(28, options.store().priorityBoostIntervalMinutes());
    assertFalse(options.store().mariadbSnapshotIsolationHint());
    assertFalse(options.circuitBreaker().enabled());
    assertEquals(
        29, options.circuitBreaker().profile(CircuitBreakerProfile.DEFAULT).slidingWindowSize());
    assertEquals(
        30,
        options.circuitBreaker().profile(CircuitBreakerProfile.DEFAULT).permittedCallsInHalfOpen());
    assertEquals(
        31, options.circuitBreaker().profile(CircuitBreakerProfile.DEFAULT).minimumCalls());
  }

  @Test
  void mapsSnapshotHintFromEnvironmentVariable() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(), Map.of("RATCHET_MARIADB_SNAPSHOT_ISOLATION_HINT", "false")));
    assertFalse(options.store().mariadbSnapshotIsolationHint());
  }

  @Test
  void maintenanceCronEnvNamesUseActionNouns() {
    assertEquals(
        "RATCHET_JOB_ARCHIVE_CRON", RatchetConfigKeys.JOB_ARCHIVE_CRON.environmentVariable());
    assertEquals("RATCHET_LOG_PURGE_CRON", RatchetConfigKeys.LOG_PURGE_CRON.environmentVariable());
  }

  @Test
  void mapsThreadFactoryJndiFromProperty() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(
                    "ratchet.worker.thread-factory-jndi",
                    "java:jboss/ee/concurrency/factory/RatchetCoordinator"),
                Map.of()));

    assertEquals(
        "java:jboss/ee/concurrency/factory/RatchetCoordinator",
        options.execution().threadFactoryJndi());
  }

  @Test
  void mapsThreadFactoryJndiFromEnvironmentVariable() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of(),
                Map.of(
                    "RATCHET_WORKER_THREAD_FACTORY_JNDI",
                    "java:jboss/ee/concurrency/factory/RatchetCoordinator")));

    assertEquals(
        "java:jboss/ee/concurrency/factory/RatchetCoordinator",
        options.execution().threadFactoryJndi());
  }

  @Test
  void threadFactoryJndiUsesWorkerEnvironmentVariableName() {
    assertEquals(
        "RATCHET_WORKER_THREAD_FACTORY_JNDI",
        RatchetConfigKeys.WORKER_THREAD_FACTORY_JNDI.environmentVariable());
  }

  @Test
  void skipsSourceThatThrowsAndUsesNextSource() {
    RatchetOptions options =
        optionsFrom(
            (propertyName, environmentVariable) -> {
              if ("ratchet.poller.batch-size".equals(propertyName)) {
                throw new IllegalStateException("source down");
              }
              return Optional.empty();
            },
            new MapRatchetConfigSource(Map.of("ratchet.poller.batch-size", "88"), Map.of()));

    assertEquals(88, options.polling().batchSize());
  }

  @Test
  void treatsNullOptionalFromSourceAsAbsent() {
    RatchetOptions options =
        optionsFrom(
            (propertyName, environmentVariable) -> null,
            new MapRatchetConfigSource(Map.of("ratchet.poller.batch-size", "89"), Map.of()));

    assertEquals(89, options.polling().batchSize());
  }

  @Test
  void emptyStringFallsBackToTypedDefault() {
    RatchetOptions options =
        optionsFrom(new MapRatchetConfigSource(Map.of("ratchet.poller.batch-size", ""), Map.of()));

    assertEquals(RatchetOptions.defaults().polling().batchSize(), options.polling().batchSize());
  }

  @Test
  void unparseableNumericValueFallsBackToTypedDefault() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(Map.of("ratchet.poller.batch-size", "abc"), Map.of()));

    assertEquals(RatchetOptions.defaults().polling().batchSize(), options.polling().batchSize());
  }

  @Test
  void enumConfigValuesAreCaseInsensitive() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(Map.of("ratchet.isolation-check", "warn"), Map.of()));

    assertEquals(RatchetOptions.IsolationCheckMode.WARN, options.store().isolationCheckMode());
  }

  @Test
  void strictBooleanConfigRejectsNonBooleanAndFallsBackToDefault() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of("ratchet.worker.virtual-counter-accounting", "sometimes"), Map.of()));

    assertFalse(options.execution().virtualCounterAccounting());
  }

  @Test
  void invalidThreadingModeFallsBackToPlatform() {
    RatchetOptions options =
        optionsFrom(
            new MapRatchetConfigSource(
                Map.of("ratchet.worker.default-threading-mode", "bogus"), Map.of()));

    assertEquals(RatchetOptions.ThreadingMode.PLATFORM, options.execution().defaultThreadingMode());
  }

  @Test
  void fromEnvironmentReadsSystemPropertiesWithoutAdditionalSources() {
    String property = "ratchet.poller.batch-size";
    String previous = System.getProperty(property);
    try {
      System.setProperty(property, "321");

      RatchetOptions options = RatchetOptionsFactory.fromEnvironment();

      assertEquals(321, options.polling().batchSize());
    } finally {
      if (previous == null) {
        System.clearProperty(property);
      } else {
        System.setProperty(property, previous);
      }
    }
  }

  @Test
  void builderFromEnvironmentReadsSystemPropertiesAndTypedOverridesWin() {
    String batchSizeProperty = "ratchet.poller.batch-size";
    String autoMigrateProperty = "ratchet.schema.auto-migrate";
    String previousBatchSize = System.getProperty(batchSizeProperty);
    String previousAutoMigrate = System.getProperty(autoMigrateProperty);
    try {
      System.setProperty(batchSizeProperty, "321");
      System.setProperty(autoMigrateProperty, "true");

      RatchetOptions options =
          RatchetOptionsFactory.builderFromEnvironment()
              .schema(schema -> schema.autoMigrate(false))
              .build();

      assertEquals(321, options.polling().batchSize());
      assertFalse(options.schema().autoMigrate());
    } finally {
      if (previousBatchSize == null) {
        System.clearProperty(batchSizeProperty);
      } else {
        System.setProperty(batchSizeProperty, previousBatchSize);
      }
      if (previousAutoMigrate == null) {
        System.clearProperty(autoMigrateProperty);
      } else {
        System.setProperty(autoMigrateProperty, previousAutoMigrate);
      }
    }
  }

  private static RatchetOptions optionsFrom(RatchetConfigSource... sources) {
    return RatchetOptionsFactory.from(new DefaultRatchetConfig(List.of(sources)));
  }

  private static void assertMatchesDefaults(RatchetOptions defaults, RatchetOptions options) {
    assertEquals(defaults.polling(), options.polling());
    assertEquals(defaults.execution(), options.execution());
    assertEquals(defaults.node(), options.node());
    assertEquals(defaults.recurring(), options.recurring());
    assertEquals(defaults.retryBuffer(), options.retryBuffer());
    assertEquals(defaults.timeout(), options.timeout());
    assertEquals(defaults.maintenance(), options.maintenance());
    assertEquals(defaults.schema(), options.schema());
    assertEquals(defaults.payload(), options.payload());
    assertEquals(defaults.security(), options.security());
    assertEquals(defaults.store(), options.store());
    assertEquals(defaults.circuitBreaker(), options.circuitBreaker());
  }

  private record MapRatchetConfigSource(
      Map<String, String> properties, Map<String, String> environment)
      implements RatchetConfigSource {

    @Override
    public Optional<String> get(String propertyName, String environmentVariable) {
      return value(environment, environmentVariable).or(() -> value(properties, propertyName));
    }

    private static Optional<String> value(Map<String, String> values, String key) {
      if (key == null) {
        return Optional.empty();
      }
      return Optional.ofNullable(values.get(key));
    }
  }
}
