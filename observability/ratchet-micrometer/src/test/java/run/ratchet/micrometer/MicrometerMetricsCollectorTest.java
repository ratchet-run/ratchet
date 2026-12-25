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
package run.ratchet.micrometer;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Field;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobType;
import run.ratchet.api.SignalDecision;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.ProtectedSurface;

class MicrometerMetricsCollectorTest {
  @Test
  void countsLostLinesByReason() {
    var registry = new SimpleMeterRegistry();
    var collector = new MicrometerMetricsCollector(registry);
    collector.jobLogsLost("full", 3);
    collector.jobLogsLost("store", 2);
    assertEquals(3.0, registry.get("ratchet.logs.lost").tag("reason", "full").counter().count());
    assertEquals(2.0, registry.get("ratchet.logs.lost").tag("reason", "store").counter().count());
  }

  @Test
  void recordsBatchCountsAndParallelRunTime() {
    var registry = new SimpleMeterRegistry();
    new MicrometerMetricsCollector(registry).batchCompleted(4, 3, 1, 100, 280);
    assertEquals(4.0, registry.get("ratchet.batch.size").summary().totalAmount());
    assertEquals(3.0, registry.get("ratchet.batch.succeeded").counter().count());
    assertEquals(1.0, registry.get("ratchet.batch.failed").counter().count());
    assertEquals(
        100.0, registry.get("ratchet.batch.elapsed").timer().totalTime(TimeUnit.MILLISECONDS));
    assertEquals(
        280.0, registry.get("ratchet.batch.child.run").timer().totalTime(TimeUnit.MILLISECONDS));
  }

  @Test
  void countsLostFinalWritesByKind() {
    var registry = new SimpleMeterRegistry();
    var collector = new MicrometerMetricsCollector(registry);
    collector.finalStateWriteLost("checkpoint");
    collector.finalStateWriteLost("checkpoint");
    collector.finalStateWriteLost("progress");
    var losses = registry.get("ratchet.store.final.state.lost");
    assertEquals(2.0, losses.tag("kind", "checkpoint").counter().count());
    assertEquals(
        1.0,
        registry.get("ratchet.store.final.state.lost").tag("kind", "progress").counter().count());
  }

  @Test
  void bundledCoordinatorTransportsAndFailuresKeepTheirTags() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);
    for (String transport : new String[] {"jms", "postgresql", "hazelcast", "infinispan"}) {
      for (String outcome :
          new String[] {
            "parse_failure",
            "transport_failure",
            "listener_failure",
            "ignored_provider_error",
            "pre_registration_overflow"
          }) {
        collector.clusterWakeupReceived(transport, outcome);
        assertEquals(
            1.0,
            registry
                .get("ratchet.wakeup.cluster.receive")
                .tags("transport", transport, "outcome", outcome)
                .counter()
                .count());
      }
    }
  }

  @Test
  void encryptionIntegrityViolationPublishesEveryProtectedSurface() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    for (ProtectedSurface surface : ProtectedSurface.values()) {
      collector.encryptionIntegrityViolation(UUID.randomUUID(), surface.name());
    }

    for (ProtectedSurface surface : ProtectedSurface.values()) {
      assertEquals(
          1.0,
          registry
              .get("ratchet.encryption.integrity.violations")
              .tag("surface", surface.name())
              .counter()
              .count());
    }
  }

  @Test
  void encryptionIntegrityViolationAppliesSurfaceTagPolicy() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.encryptionIntegrityViolation(UUID.randomUUID(), "customer-secret-column");

    assertEquals(
        1.0,
        registry
            .get("ratchet.encryption.integrity.violations")
            .tag("surface", "OTHER")
            .counter()
            .count());
    assertNull(
        registry
            .find("ratchet.encryption.integrity.violations")
            .tag("surface", "customer-secret-column")
            .counter());
  }

  @Test
  void encryptionIntegrityViolationAcceptsExplicitlyAllowlistedSurface() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricTagPolicy tagPolicy =
        MicrometerMetricTagPolicy.builder().allowValue("surface", "CUSTOM_BLOB").build();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry, tagPolicy);

    collector.encryptionIntegrityViolation(UUID.randomUUID(), "CUSTOM_BLOB");

    assertEquals(
        1.0,
        registry
            .get("ratchet.encryption.integrity.violations")
            .tag("surface", "CUSTOM_BLOB")
            .counter()
            .count());
  }

  @Test
  void jobTargetMissingCountsHandBacksByType() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.jobTargetMissing(UUID.randomUUID(), JobType.SINGLE);
    collector.jobTargetMissing(UUID.randomUUID(), JobType.SINGLE);

    assertEquals(
        2.0, registry.get("ratchet.jobs.target_missing").tag("type", "SINGLE").counter().count());
  }

  @Test
  void recurringRunSkippedCountsSkippedRuns() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.recurringRunSkipped(UUID.randomUUID());
    collector.recurringRunSkipped(UUID.randomUUID());

    assertEquals(2.0, registry.get("ratchet.recurring.skipped").counter().count());
  }

  @Test
  void countersDoNothingWithoutARegistry() {
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector();

    assertDoesNotThrow(() -> collector.jobTargetMissing(UUID.randomUUID(), JobType.SINGLE));
    assertDoesNotThrow(() -> collector.recurringRunSkipped(UUID.randomUUID()));
  }

  @Test
  void encryptionEnvelopeVersionSkewPublishesBoundedVersionGap() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.encryptionEnvelopeVersionSkew(UUID.randomUUID(), 2, 1);
    collector.encryptionEnvelopeVersionSkew(UUID.randomUUID(), 10, 1);
    collector.encryptionEnvelopeVersionSkew(UUID.randomUUID(), 1, 1);

    var nextVersion =
        registry
            .find("ratchet.encryption.envelope.version_skew")
            .tag("version_gap", "next")
            .counter();
    var multipleVersionsAhead =
        registry
            .find("ratchet.encryption.envelope.version_skew")
            .tag("version_gap", "multiple_versions_ahead")
            .counter();
    var notNewer =
        registry
            .find("ratchet.encryption.envelope.version_skew")
            .tag("version_gap", "not_newer")
            .counter();
    assertNotNull(nextVersion);
    assertNotNull(multipleVersionsAhead);
    assertNotNull(notNewer);
    assertEquals(1.0, nextVersion.count());
    assertEquals(1.0, multipleVersionsAhead.count());
    assertEquals(1.0, notNewer.count());
    assertEquals(3, registry.find("ratchet.encryption.envelope.version_skew").counters().size());
    assertNull(
        registry.find("ratchet.encryption.envelope.version_skew").tag("version", "2").counter());
    assertNull(
        registry
            .find("ratchet.encryption.envelope.version_skew")
            .tag("max_supported_version", "1")
            .counter());
  }

  @Test
  void jobFailedTagsByBoundedFamily() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.jobFailed(
        new UUID(0L, 1L),
        JobType.SINGLE,
        new RuntimeException("wrapped", new TimeoutException()),
        2);

    assertEquals(
        1.0,
        registry
            .get("ratchet.jobs.failed")
            .tag("type", "SINGLE")
            .tag("family", "TIMEOUT")
            .counter()
            .count());
    assertNull(
        registry
            .find("ratchet.jobs.failed")
            .tags("type", "SINGLE", "exception", "RuntimeException")
            .counter());
  }

  @Test
  void jobFailedTagsValidationBusinessAndUnknownFamilies() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.jobFailed(
        new UUID(0L, 11L), JobType.SINGLE, new IllegalArgumentException("bad input"), 1);
    collector.jobFailed(
        new UUID(0L, 12L), JobType.SINGLE, new OrderRejectedException("customer rule"), 1);
    collector.jobFailed(new UUID(0L, 13L), JobType.SINGLE, new NullPointerException("bug"), 1);

    assertJobFailureFamily(registry, "VALIDATION");
    assertJobFailureFamily(registry, "BUSINESS");
    assertJobFailureFamily(registry, "UNKNOWN");
  }

  @Test
  void callbackFailedTagsByBoundedFamily() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.callbackFailed(
        new UUID(0L, 2L),
        JobType.BATCH,
        new RuntimeException("wrapped", new RatchetTransientStoreException("transient")),
        1);

    assertEquals(
        1.0,
        registry
            .get("ratchet.callbacks.failed")
            .tag("type", "BATCH")
            .tag("family", "TRANSIENT")
            .counter()
            .count());
  }

  @Test
  void callbackFailedTagsValidationBusinessAndUnknownFamilies() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.callbackFailed(
        new UUID(0L, 21L), JobType.BATCH, new IllegalArgumentException("bad input"), 1);
    collector.callbackFailed(
        new UUID(0L, 22L), JobType.BATCH, new OrderRejectedException("customer rule"), 1);
    collector.callbackFailed(new UUID(0L, 23L), JobType.BATCH, new NullPointerException("bug"), 1);

    assertCallbackFailureFamily(registry, "VALIDATION");
    assertCallbackFailureFamily(registry, "BUSINESS");
    assertCallbackFailureFamily(registry, "UNKNOWN");
  }

  @Test
  void claimingStoppedGaugeResetsForReplacementCollector() {
    var registry = new SimpleMeterRegistry();
    var collector = new MicrometerMetricsCollector(registry);
    collector.pollerClaimingStopped();
    assertEquals(1.0, registry.get("ratchet.poller.claiming.stopped").gauge().value());
    new MicrometerMetricsCollector(registry);
    assertEquals(0.0, registry.get("ratchet.poller.claiming.stopped").gauge().value());
  }

  @Test
  void pollerBreakerStatePublishesGauge() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.pollerBreakerState("store.claim", "OPEN");

    assertEquals(
        2.0,
        registry.get("ratchet.poller.breaker.state").tag("breaker", "store.claim").gauge().value());
  }

  @Test
  void pollerBreakerStatePublishesDocumentedNumericValues() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.pollerBreakerState("store.claim", "HALF_OPEN");
    assertEquals(
        1.0,
        registry.get("ratchet.poller.breaker.state").tag("breaker", "store.claim").gauge().value());

    collector.pollerBreakerState("store.claim", "CLOSED");
    assertEquals(
        0.0,
        registry.get("ratchet.poller.breaker.state").tag("breaker", "store.claim").gauge().value());

    collector.pollerBreakerState("store.claim", "unexpected");
    assertEquals(
        0.0,
        registry.get("ratchet.poller.breaker.state").tag("breaker", "store.claim").gauge().value());
  }

  @Test
  void resilienceCircuitBreakerStatePublishesPerServiceGauge() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricTagPolicy tagPolicy =
        MicrometerMetricTagPolicy.builder().allowValue("service", "payments").build();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry, tagPolicy);

    collector.circuitBreakerState("payments", "EXTERNAL_API", "OPEN");
    assertEquals(
        2.0,
        registry
            .get("ratchet.circuit.breaker.state")
            .tag("service", "payments")
            .tag("profile", "EXTERNAL_API")
            .gauge()
            .value());

    collector.circuitBreakerState("payments", "EXTERNAL_API", "HALF_OPEN");
    assertEquals(
        1.0,
        registry
            .get("ratchet.circuit.breaker.state")
            .tag("service", "payments")
            .tag("profile", "EXTERNAL_API")
            .gauge()
            .value());
  }

  @Test
  void resilienceCircuitBreakerStateSkipsServicesOutsideTheAllowlist() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    for (int tenant = 0; tenant < 100; tenant++) {
      collector.circuitBreakerState("tenant-" + tenant, "EXTERNAL_API", "OPEN");
    }

    assertEquals(0, registry.find("ratchet.circuit.breaker.state").meters().size());
    assertEquals(0, cacheSize(collector, "circuitBreakerStates"));
  }

  @Test
  void replacementCollectorRebindsBreakerGauges() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricTagPolicy tagPolicy =
        MicrometerMetricTagPolicy.builder().allowValue("service", "payments").build();
    MicrometerMetricsCollector first = new MicrometerMetricsCollector(registry, tagPolicy);
    first.circuitBreakerState("payments", "EXTERNAL_API", "OPEN");

    MicrometerMetricsCollector replacement = new MicrometerMetricsCollector(registry, tagPolicy);
    replacement.circuitBreakerState("payments", "EXTERNAL_API", "CLOSED");

    assertEquals(
        0.0,
        registry
            .get("ratchet.circuit.breaker.state")
            .tag("service", "payments")
            .tag("profile", "EXTERNAL_API")
            .gauge()
            .value());
  }

  @Test
  void replacementCollectorRebindsPollerBreakerGauges() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector first = new MicrometerMetricsCollector(registry);
    first.pollerBreakerState("store.claim", "OPEN");

    MicrometerMetricsCollector replacement = new MicrometerMetricsCollector(registry);
    replacement.pollerBreakerState("store.claim", "CLOSED");

    assertEquals(
        0.0,
        registry.get("ratchet.poller.breaker.state").tag("breaker", "store.claim").gauge().value());
  }

  @Test
  void signalMetricsUseBoundedTypeAndOutcomeTags() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);
    UUID jobId = new UUID(0L, 3L);

    collector.signalWaiting(jobId, JobType.SINGLE, "approval");
    collector.signalDelivered(jobId, JobType.SINGLE, "approval", SignalDecision.Outcome.REJECTED);
    collector.signalTimedOut(jobId, JobType.SINGLE, "approval");
    collector.signalCancelled(jobId, JobType.SINGLE, "approval");

    assertEquals(
        1.0,
        registry
            .get("ratchet.signal.waiting")
            .tag("type", "SINGLE")
            .tag("signal_key", "OTHER")
            .counter()
            .count());
    assertEquals(
        1.0,
        registry
            .get("ratchet.signal.delivered")
            .tag("type", "SINGLE")
            .tag("signal_key", "OTHER")
            .tag("outcome", "REJECTED")
            .counter()
            .count());
    assertEquals(
        1.0,
        registry
            .get("ratchet.signal.timed_out")
            .tag("type", "SINGLE")
            .tag("signal_key", "OTHER")
            .counter()
            .count());
    assertEquals(
        1.0,
        registry
            .get("ratchet.signal.cancelled")
            .tag("type", "SINGLE")
            .tag("signal_key", "OTHER")
            .counter()
            .count());
    assertNull(registry.find("ratchet.signal.waiting").tag("signal_key", "approval").counter());
  }

  @Test
  void signalMetricsCanTagAllowlistedSignalKeys() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricTagPolicy tagPolicy =
        MicrometerMetricTagPolicy.builder().allowValue("signal_key", "approval").build();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry, tagPolicy);
    UUID jobId = new UUID(0L, 31L);

    collector.signalWaiting(jobId, JobType.SINGLE, "approval");
    collector.signalDelivered(jobId, JobType.SINGLE, "approval", SignalDecision.Outcome.APPROVED);
    collector.signalTimedOut(jobId, JobType.SINGLE, "approval");
    collector.signalCancelled(jobId, JobType.SINGLE, "approval");

    assertEquals(
        1.0,
        registry
            .get("ratchet.signal.waiting")
            .tag("type", "SINGLE")
            .tag("signal_key", "approval")
            .counter()
            .count());
    assertEquals(
        1.0,
        registry
            .get("ratchet.signal.delivered")
            .tag("type", "SINGLE")
            .tag("signal_key", "approval")
            .tag("outcome", "APPROVED")
            .counter()
            .count());
    assertEquals(
        1.0,
        registry
            .get("ratchet.signal.timed_out")
            .tag("type", "SINGLE")
            .tag("signal_key", "approval")
            .counter()
            .count());
    assertEquals(
        1.0,
        registry
            .get("ratchet.signal.cancelled")
            .tag("type", "SINGLE")
            .tag("signal_key", "approval")
            .counter()
            .count());
  }

  @Test
  void storeOperationKeepsBusyClaimSettlementDistinct() {
    var registry = new SimpleMeterRegistry();
    new MicrometerMetricsCollector(registry)
        .storeOperation("mysql", "settle_claim", "busy", 1_000L);
    assertEquals(
        1L,
        registry
            .get("ratchet.store.operation")
            .tags("store", "mysql", "operation", "settle_claim", "outcome", "busy")
            .timer()
            .count());
  }

  @Test
  void storeOperationKeepsKnownRetryOutcomesDistinct() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    for (String outcome : new String[] {"updated", "miss", "transient_failure", "custom"}) {
      collector.storeOperation("mysql", "increment_retry_attempt", outcome, 1_000L);
    }

    for (String outcome : new String[] {"updated", "miss", "transient_failure", "OTHER"}) {
      assertEquals(
          1L,
          registry
              .get("ratchet.store.operation")
              .tags("store", "mysql", "operation", "increment_retry_attempt", "outcome", outcome)
              .timer()
              .count());
    }
    assertNull(registry.find("ratchet.store.operation").tag("outcome", "custom").timer());
  }

  @Test
  void stringTagsCollapseUnknownValuesByDefault() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);

    collector.localWakeup("tenant-123");
    collector.storeOperation("mysql", "customer_123_lookup", "success", 1_000L);

    assertEquals(
        1.0, registry.get("ratchet.wakeup.local").tag("source", "OTHER").counter().count());
    assertNull(registry.find("ratchet.wakeup.local").tag("source", "tenant-123").counter());
    assertEquals(
        1.0,
        registry
            .get("ratchet.store.operation")
            .tag("store", "mysql")
            .tag("operation", "OTHER")
            .tag("outcome", "success")
            .timer()
            .count());
    assertNull(
        registry.find("ratchet.store.operation").tag("operation", "customer_123_lookup").timer());
  }

  @Test
  void repeatedMetricCallsReuseCachedCountersAndTimers() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry);
    UUID jobId = new UUID(0L, 4L);

    collector.jobStarted(jobId, JobType.SINGLE, JobPriority.NORMAL);
    collector.jobStarted(jobId, JobType.SINGLE, JobPriority.NORMAL);
    collector.jobCompleted(jobId, JobType.SINGLE, 10L);
    collector.jobCompleted(jobId, JobType.SINGLE, 20L);

    assertEquals(
        2.0,
        registry
            .get("ratchet.jobs.started")
            .tag("type", "SINGLE")
            .tag("priority", "NORMAL")
            .counter()
            .count());
    assertEquals(
        2.0, registry.get("ratchet.jobs.completed").tag("type", "SINGLE").counter().count());
    assertEquals(2L, registry.get("ratchet.jobs.duration").tag("type", "SINGLE").timer().count());
    assertEquals(2, cacheSize(collector, "counters"));
    assertEquals(1, cacheSize(collector, "timers"));
  }

  @Test
  void customStringMetricTagsRequireExplicitOptIn() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerMetricTagPolicy tagPolicy =
        MicrometerMetricTagPolicy.builder()
            .allowValue("source", "tenant-tier-gold")
            .allowValue("operation", "tenant_tier_lookup")
            .allowValue("store", "mysql")
            .allowValue("outcome", "success")
            .build();
    MicrometerMetricsCollector collector = new MicrometerMetricsCollector(registry, tagPolicy);

    collector.localWakeup("tenant-tier-gold");
    collector.storeOperation("mysql", "tenant_tier_lookup", "success", 1_000L);
    collector.jobsClaimed("SINGLE", 1);

    assertEquals(
        1.0,
        registry.get("ratchet.wakeup.local").tag("source", "tenant-tier-gold").counter().count());
    assertEquals(
        1.0,
        registry
            .get("ratchet.store.operation")
            .tag("store", "mysql")
            .tag("operation", "tenant_tier_lookup")
            .tag("outcome", "success")
            .timer()
            .count());
    assertEquals(
        1.0,
        registry
            .get("ratchet.poller.claimed.jobs")
            .tag("execution_type", "SINGLE")
            .counter()
            .count());
  }

  private static void assertJobFailureFamily(SimpleMeterRegistry registry, String family) {
    assertEquals(
        1.0,
        registry
            .get("ratchet.jobs.failed")
            .tag("type", "SINGLE")
            .tag("family", family)
            .counter()
            .count());
  }

  private static void assertCallbackFailureFamily(SimpleMeterRegistry registry, String family) {
    assertEquals(
        1.0,
        registry
            .get("ratchet.callbacks.failed")
            .tag("type", "BATCH")
            .tag("family", family)
            .counter()
            .count());
  }

  @SuppressWarnings("unchecked")
  private static int cacheSize(MicrometerMetricsCollector collector, String fieldName)
      throws ReflectiveOperationException {
    Field field = MicrometerMetricsCollector.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    return ((Map<?, ?>) field.get(collector)).size();
  }

  private static final class OrderRejectedException extends RuntimeException {

    private OrderRejectedException(String message) {
      super(message);
    }
  }
}
