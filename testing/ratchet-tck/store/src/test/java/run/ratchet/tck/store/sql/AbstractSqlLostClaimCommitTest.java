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
package run.ratchet.tck.store.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.store.entity.JobExecutionType.SINGLE;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.spi.ClaimSettlement;
import run.ratchet.tck.store.JpaContainerFixture;

/** Checks settlement after a disconnect on either side of the database commit. */
public abstract class AbstractSqlLostClaimCommitTest {
  private static final String LIVE = "live-node";
  private static final String PEER = "peer-node";

  protected abstract JpaContainerFixture fixture();

  protected abstract CommitReplyRelay relay();

  @BeforeEach
  @AfterEach
  void clean() {
    fixture().cleanupStore();
  }

  @Test
  void lostCommitReplyReturnsClaimsWhileNodeLives() throws Exception {
    var claims = loseCommit(CommitReplyRelay.Fault.REPLY);
    for (var claim : claims) {
      assertEquals(ClaimSettlement.RELEASED, settle(claim));
    }
    try (var connection = fixture().openConnection();
        var statement = connection.createStatement();
        var result =
            statement.executeQuery(
                "SELECT status, claim_seq, crash_count FROM scheduler_job_queue")) {
      int count = 0;
      while (result.next()) {
        assertEquals("PENDING", result.getString(1));
        assertEquals(1, result.getLong(2));
        assertEquals(0, result.getInt(3));
        count++;
      }
      assertEquals(3, count);
    }
    assertPeerClaims(claims, 2);
  }

  @Test
  void lostCommitRequestRollsBack() throws Exception {
    var claims = loseCommit(CommitReplyRelay.Fault.REQUEST);
    long start = System.nanoTime();
    for (var claim : claims) {
      var result = settle(claim);
      while (result == ClaimSettlement.BUSY
          && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(30)) {
        Thread.sleep(100);
        result = settle(claim);
      }
      assertEquals(ClaimSettlement.NOT_HELD, result);
    }
    assertPeerClaims(claims, 1);
  }

  private ClaimSettlement settle(JobClaimDto claim) {
    return fixture().transactionalCompletionStore().settleClaim(claim.id(), LIVE, claim.claimSeq());
  }

  private List<JobClaimDto> loseCommit(CommitReplyRelay.Fault fault) throws Exception {
    fixture().store().upsertHeartbeat(LIVE, Instant.now().plusSeconds(120));
    var ids = Set.of(createJob(), createJob(), createJob());
    var claims = new ArrayList<JobClaimDto>();
    try {
      // Abandon the failed transaction's thread-local EntityManager with this thread.
      Runnable work =
          () -> {
            claims.addAll(claim(LIVE));
            relay().arm(fault);
          };
      var task =
          new FutureTask<>(
              () -> assertThrows(RuntimeException.class, () -> fixture().runInTransaction(work)));
      var thread = new Thread(task, "lost-commit-claim");
      thread.setDaemon(true);
      thread.start();
      task.get(60, TimeUnit.SECONDS);
      assertTrue(relay().fired(), "Relay did not fire");
      assertEquals(3, claims.size());
      assertEquals(ids, claims.stream().map(JobClaimDto::id).collect(Collectors.toSet()));
      return claims;
    } finally {
      relay().disarm();
    }
  }

  private UUID createJob() {
    return fixture().store().create(fixture().newPendingJob()).getId();
  }

  private List<JobClaimDto> claim(String node) {
    return fixture().store().claimNextBatchOptimized(SINGLE, 10, node);
  }

  private void assertPeerClaims(List<JobClaimDto> expected, long seq) {
    var peer = claim(PEER);
    assertEquals(
        expected.stream().map(JobClaimDto::id).collect(Collectors.toSet()),
        peer.stream().map(JobClaimDto::id).collect(Collectors.toSet()));
    assertEquals(Collections.nCopies(3, seq), peer.stream().map(JobClaimDto::claimSeq).toList());
  }
}
