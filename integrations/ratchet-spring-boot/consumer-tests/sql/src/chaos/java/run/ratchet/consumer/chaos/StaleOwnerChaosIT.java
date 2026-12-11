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
package run.ratchet.consumer.chaos;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class StaleOwnerChaosIT {
  private static final Duration ORPHAN_GRACE = Duration.ofSeconds(3);

  @Test
  void staleIncarnationCannotCommitNewOwnersJob() throws Exception {
    // Leave periodic scans outside this scenario. Stopping an entire JVM during a scan
    // can freeze an uncommitted database lease write even after the logical lease expires.
    try (var cluster =
        new ChaosCluster(
            3,
            Map.of(
                "ratchet.node.orphan-grace-seconds", ORPHAN_GRACE.toSeconds(),
                "ratchet.node.orphan-scan-interval-seconds", Duration.ofMinutes(5).toSeconds()))) {
      String job = cluster.submitGated("stale-owner", 0, 0, "body", 2);
      var a = cluster.gates.awaitHit("body", job, incarnation -> true, Duration.ofSeconds(30));
      int owner = cluster.index(a.incarnation());
      cluster.stop(owner);
      long recoveryDeadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
      awaitStoppedOwnerGrace(cluster, recoveryDeadline);
      var b = recoverReplacement(cluster, a, owner, recoveryDeadline);
      cluster.resume(owner);
      cluster.gates.release(a.hitId());
      long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
      while (System.nanoTime() < deadline
          && cluster.ledger().commits().stream().noneMatch(c -> c.jobId().equals(job)))
        Thread.sleep(50);
      // A correct fence leaves B free to commit after this bounded observation window.
      cluster.gates.release(b.hitId());
      var violations = cluster.settle(Duration.ofSeconds(90));
      RunReport.assertClean(
          "stale-owner", cluster.store(), cluster.timeline, cluster.ledger(), violations);
      var attempts =
          cluster.ledger().attempts().stream()
              .filter(attempt -> attempt.jobId().equals(job))
              .toList();
      var stale =
          attempts.stream()
              .filter(attempt -> attempt.incarnation().equals(a.incarnation()))
              .toList();
      var current =
          attempts.stream()
              .filter(attempt -> attempt.incarnation().equals(b.incarnation()))
              .toList();
      assertEquals(1, stale.size(), "Expected one attempt from the stopped owner");
      assertEquals(1, current.size(), "Expected one attempt from the new owner");
      assertEquals(
          "superseded", stale.get(0).checkpointResult(), "Stale checkpoint must be fenced");
      assertEquals("ok", current.get(0).checkpointResult(), "Current checkpoint must be stored");
      assertEquals("false", stale.get(0).currentAttempt(), "Stale owner must observe supersession");
      assertEquals(
          "true", current.get(0).currentAttempt(), "New owner must observe its live claim");
    }
  }

  @Test
  void periodicRecoveryPreservesALiveReplacementClaim() throws Exception {
    assumeTrue("mysql".equals(System.getProperty("store", "postgresql")), "MySQL incident fixture");
    try (var cluster =
        new ChaosCluster(
            3,
            Map.of(
                "ratchet.node.orphan-grace-seconds", ORPHAN_GRACE.toSeconds(),
                "ratchet.node.orphan-scan-interval-seconds", Duration.ofMinutes(5).toSeconds()))) {
      String job = cluster.submitGated("periodic-after-takeover", 0, 0, "body", 2);
      var original = cluster.gates.awaitHit("body", job, ignored -> true, Duration.ofSeconds(30));
      int owner = cluster.index(original.incarnation());
      var previous = cluster.probe.claim(job);
      assertNotNull(previous, "original claim");
      cluster.stop(owner);
      long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
      awaitStoppedOwnerGrace(cluster, deadline);
      var replacement = recoverReplacement(cluster, original, owner, deadline);
      int replacementOwner = cluster.index(replacement.incarnation());
      int scanner =
          IntStream.range(0, cluster.nodes().size())
              .filter(node -> node != owner && node != replacementOwner)
              .findFirst()
              .orElseThrow();
      var claimed = cluster.probe.claim(job);
      assertNotNull(claimed, "replacement claim");
      assertEquals("RUNNING", claimed.status());
      assertEquals(cluster.nodeId(replacementOwner), claimed.owner());
      assertTrue(claimed.sequence() > previous.sequence());
      long pickedAt = ChronoUnit.MICROS.between(Instant.EPOCH, Instant.parse(claimed.pickedAt()));
      long eligibleAfter = pickedAt + TimeUnit.SECONDS.toMicros(ORPHAN_GRACE.toSeconds());
      await().atMost(Duration.ofSeconds(15)).until(() -> cluster.clock.now() > eligibleAfter);

      // Only the third node starts periodic recovery. A remains stopped and B's body is gated.
      String trace =
          cluster
              .node(scanner)
              .post("/observe-periodic-recovery?jobId=" + job, Duration.ofSeconds(25));
      var scan = new ObjectMapper().readValue(trace, StoreProbe.RecoveryScan.class);
      assertClaim(scan.before(), claimed.owner(), claimed.sequence(), trace);
      assertClaim(scan.after(), claimed.owner(), claimed.sequence(), trace);
      Instant cutoff = Instant.parse(scan.cutoff());
      assertTrue(Instant.parse(scan.before().pickedAt()).isBefore(cutoff), trace);
      assertNotNull(scan.before().heartbeat(), trace);
      assertFalse(Instant.parse(scan.before().heartbeat()).isBefore(cutoff), trace);
      assertNotNull(scan.after().heartbeat(), trace);
      assertFalse(Instant.parse(scan.after().heartbeat()).isBefore(cutoff), trace);

      cluster.resume(owner);
      cluster.gates.release(original.hitId());
      await()
          .atMost(Duration.ofSeconds(15))
          .until(
              () ->
                  cluster.ledger().attempts().stream()
                      .anyMatch(
                          attempt ->
                              attempt.jobId().equals(job)
                                  && attempt.incarnation().equals(original.incarnation())
                                  && "superseded".equals(attempt.checkpointResult())));
      cluster.gates.release(replacement.hitId());
      var violations = cluster.settle(Duration.ofSeconds(90));
      var ledger = cluster.ledger();
      RunReport.assertClean(
          "periodic-after-takeover", cluster.store(), cluster.timeline, ledger, violations);
      var commits = ledger.commits().stream().filter(commit -> commit.jobId().equals(job)).toList();
      assertEquals(1, commits.size(), trace);
      assertEquals("SUCCEEDED", commits.get(0).terminalStatus(), trace);
      assertEquals(replacement.incarnation(), commits.get(0).incarnation(), trace);
    }
  }

  private static void assertClaim(
      StoreProbe.Claim claim, String owner, long sequence, String trace) {
    assertNotNull(claim, trace);
    assertEquals("RUNNING", claim.status(), trace);
    assertEquals(owner, claim.owner(), trace);
    assertEquals(sequence, claim.sequence(), trace);
  }

  private static void awaitStoppedOwnerGrace(ChaosCluster cluster, long deadline)
      throws InterruptedException {
    long staleAt = cluster.clock.now() + TimeUnit.NANOSECONDS.toMicros(ORPHAN_GRACE.toNanos());
    while (cluster.clock.now() <= staleAt) {
      if (System.nanoTime() >= deadline) {
        throw new AssertionError("Database clock did not pass the stopped owner's heartbeat grace");
      }
      Thread.sleep(50);
    }
  }

  private static Gates.Hit recoverReplacement(
      ChaosCluster cluster, Gates.Hit original, int owner, long deadline) throws Exception {
    int nodeCount = cluster.nodes().size();
    int offset = 1;
    long remaining;
    while ((remaining = deadline - System.nanoTime()) > 0) {
      // A successful POST can mean the scan skipped a held lease. Wait for the actual new owner.
      cluster
          .node((owner + offset) % nodeCount)
          .post(
              "/recover-orphans",
              Duration.ofNanos(Math.min(remaining, TimeUnit.SECONDS.toNanos(20))));
      var replacement =
          cluster.gates.pollHit(
              "body",
              original.jobId(),
              incarnation -> !incarnation.equals(original.incarnation()),
              Duration.ofNanos(
                  Math.min(deadline - System.nanoTime(), TimeUnit.SECONDS.toNanos(1))));
      if (replacement.isPresent()) return replacement.orElseThrow();
      offset = offset % (nodeCount - 1) + 1;
    }
    throw new AssertionError("No replacement worker reached the body gate: " + original.jobId());
  }
}
