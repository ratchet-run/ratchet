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
package run.ratchet.store.mongodb;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.inc;
import static com.mongodb.client.model.Updates.set;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.ExplainVerbosity;
import com.mongodb.MongoSocketException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.BulkWriteOptions;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobExecutionType;

class MongoClaimRecoveryIT extends BaseDocumentStoreIT {
  private static final String NODE = "node-1";

  private enum Failure {
    LOST_REPLY,
    READ_BACK,
    LATE_WRITE
  }

  private final MongoSocketException lost = socketFailure();
  private Throwable releaseFailure = socketFailure();
  private Failure failure;
  private int failedReleases;
  private int selections;
  private List<? extends Bson> selection;
  private Invocation lateWrite;
  private Runnable beforeFind = () -> {};
  private Runnable beforePickup = () -> {};

  @Test
  void sameNodeWinsOneCandidateBeforeWrite() {
    UUID x = save();
    UUID y = save();
    MongoJobStoreImpl claims = claims();
    claims.setBeforeClaimWriteHook(() -> assertTrue(store().tryPickUpJob(x, NODE)));
    assertEquals(List.of(y), batch(claims));
    assertEquals(JobStatus.RUNNING, store().getJobStatus(x));
  }

  @ParameterizedTest
  @EnumSource(Failure.class)
  void unknownOutcomeIsReleasedAndCanBeClaimedOnce(Failure fault) throws Throwable {
    UUID id = save();
    MongoJobStoreImpl claims = claims();
    failure = fault;
    assertSame(
        lost, assertThrows(RatchetTransientStoreException.class, () -> batch(claims)).getCause());
    assertEquals(JobStatus.PENDING, store().getJobStatus(id));
    if (fault == Failure.LATE_WRITE) {
      assertEquals(0, ((BulkWriteResult) lateWrite.run()).getMatchedCount());
      assertEquals(JobStatus.PENDING, store().getJobStatus(id));
    }
    assertEquals(List.of(id), batch(claims));
    assertTrue(batch(claims).isEmpty());
  }

  @Test
  void failedReleaseBlocksSelectionUntilAcknowledged() {
    UUID id = save();
    MongoJobStoreImpl claims = failAndRemember(2);
    UUID other = save();
    assertSame(
        releaseFailure,
        assertThrows(RatchetTransientStoreException.class, () -> claims.claimNextBatch(10, NODE))
            .getCause());
    assertEquals(1, selections);
    assertEquals(JobStatus.RUNNING, store().getJobStatus(id));
    assertEquals(JobStatus.PENDING, store().getJobStatus(other));
    assertEquals(Set.of(id, other), Set.copyOf(batch(claims)));
  }

  @Test
  void selectionReadsOnlyTheClaimIndex() {
    save();
    batch(claims());
    String plan =
        jobs()
            .aggregate(selection)
            .hintString(MongoIndexHints.JOB_CLAIM_EXEC)
            .explain(ExplainVerbosity.QUERY_PLANNER)
            .toJson();
    assertTrue(plan.contains("\"stage\": \"IXSCAN\""), plan);
    assertFalse(plan.contains("\"stage\": \"FETCH\""), plan);
  }

  @Test
  void pickupRecoversFailedBatchBeforeReading() {
    UUID id = save();
    MongoJobStoreImpl claims = failAndRemember(1);
    assertTrue(claims.tryPickUpJob(id, NODE));
    assertEquals(2L, store().findById(id).orElseThrow().getClaimSeq());
  }

  @Test
  void lostPickupReplyIsReleasedAndCanBeClaimed() {
    UUID id = save();
    MongoJobStoreImpl claims = claims();
    failure = Failure.LOST_REPLY;
    assertSame(
        lost,
        assertThrows(RatchetTransientStoreException.class, () -> claims.tryPickUpJob(id, NODE))
            .getCause());
    assertEquals(JobStatus.PENDING, store().getJobStatus(id));
    assertEquals(List.of(id), batch(claims));
  }

  @Test
  void recoveryLeavesNewerSameNodePickupAlone() {
    UUID id = save();
    MongoJobStoreImpl claims = failAndRemember(1);
    jobs().updateOne(eq("_id", id), set("status", "PENDING"));
    assertTrue(store().tryPickUpJob(id, NODE));
    assertTrue(batch(claims).isEmpty());
    assertEquals(JobStatus.RUNNING, store().getJobStatus(id));
    assertEquals(2L, store().findById(id).orElseThrow().getClaimSeq());
  }

  @Test
  void readBackErrorReleasesClaimAndPropagatesUnchanged() {
    UUID id = save();
    AssertionError error = new AssertionError("read-back failed");
    beforeFind =
        () -> {
          throw error;
        };
    MongoJobStoreImpl claims = claims();
    assertSame(error, assertThrows(AssertionError.class, () -> batch(claims)));
    assertEquals(JobStatus.PENDING, store().getJobStatus(id));
  }

  @Test
  void savePreservesClaimDuringReadBack() {
    UUID id = save();
    beforeFind = () -> store().save(store().findById(id).orElseThrow());
    assertEquals(List.of(id), batch(claims()));
  }

  @Test
  void pickupRetriesAfterVersionChange() {
    UUID id = save();
    AtomicInteger writes = new AtomicInteger();
    beforePickup =
        () -> {
          if (writes.incrementAndGet() == 1) jobs().updateOne(eq("_id", id), inc("version", 1));
        };
    assertTrue(claims().tryPickUpJob(id, NODE));
    assertEquals(2, writes.get());
    assertEquals(1L, store().findById(id).orElseThrow().getClaimSeq());
  }

  @Test
  void failedClaimDoesNotReleaseConcurrentReadBack() throws Exception {
    UUID first = save();
    CountDownLatch reading = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    beforeFind =
        () -> {
          reading.countDown();
          try {
            assertTrue(resume.await(20, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
          }
        };
    MongoJobStoreImpl claims = claims();
    var executor = Executors.newSingleThreadExecutor();
    try {
      var result = executor.submit(() -> batch(claims));
      assertTrue(reading.await(20, TimeUnit.SECONDS));
      UUID second = save();
      failure = Failure.LOST_REPLY;
      assertThrows(RatchetTransientStoreException.class, () -> batch(claims));
      assertEquals(JobStatus.PENDING, store().getJobStatus(second));
      assertEquals(JobStatus.RUNNING, store().getJobStatus(first));
      resume.countDown();
      assertEquals(List.of(first), result.get(20, TimeUnit.SECONDS));
    } finally {
      resume.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void badDocumentDoesNotLoseHealthyClaims() {
    UUID x = save();
    UUID bad = save();
    UUID y = save();
    jobs().updateOne(eq("_id", bad), set("attempts", "invalid"));
    assertEquals(Set.of(x, y), Set.copyOf(batch(claims())));
    assertEquals(JobStatus.RUNNING, store().getJobStatus(bad));
  }

  @Test
  void entityClaimReleasesWholeBatchWhenOneDocumentCannotBeMapped() {
    UUID good = save();
    UUID bad = save();
    jobs().updateOne(eq("_id", bad), set("attempts", "invalid"));
    assertThrows(ClassCastException.class, () -> claims().claimNextBatch(10, NODE));
    assertEquals(JobStatus.PENDING, store().getJobStatus(good));
    assertEquals(JobStatus.PENDING, store().getJobStatus(bad));
  }

  @ParameterizedTest
  @MethodSource("malformedVersions")
  void malformedVersionDoesNotBlockOtherClaimsOrRecovery(Object version) {
    UUID bad = save();
    UUID first = save();
    jobs().updateOne(eq("_id", bad), set("version", version));
    assertEquals(List.of(first), batch(claims()));
    UUID second = save();
    assertTrue(batch(failAndRemember(1)).contains(second));
  }

  @ParameterizedTest
  @MethodSource("malformedVersions")
  void pickupFailsOnMalformedVersion(Object version) {
    UUID bad = save();
    jobs().updateOne(eq("_id", bad), set("version", version));
    assertTimeoutPreemptively(
        Duration.ofSeconds(20),
        () -> assertThrows(RuntimeException.class, () -> claims().tryPickUpJob(bad, NODE)));
    assertEquals(JobStatus.PENDING, store().getJobStatus(bad));
  }

  private static Stream<Arguments> malformedVersions() {
    return Stream.of("invalid", List.of(0), new Document("$exists", false), null)
        .map(Arguments::of);
  }

  @Test
  void releaseErrorKeepsTheClaimFailureAndTheClaim() {
    UUID id = save();
    MongoJobStoreImpl claims = claims();
    AssertionError error = new AssertionError("release failed");
    releaseFailure = error;
    failure = Failure.LOST_REPLY;
    failedReleases = 1;
    assertSame(error, assertThrows(AssertionError.class, () -> batch(claims)));
    assertSame(lost, error.getSuppressed()[0].getCause());
    assertEquals(List.of(id), batch(claims));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void metricsFailureDoesNotLoseClaim(boolean pickup) {
    UUID id = save();
    AtomicBoolean reported = new AtomicBoolean();
    MetricsCollector metrics =
        proxy(
            MetricsCollector.class,
            (proxy, method, args) -> {
              if (method.getName().equals("storeOperation")) {
                if (args[1].equals(pickup ? "pickup_job" : "claim_mark_running_batch"))
                  reported.set(true);
                throw new IllegalStateException("metrics failed");
              }
              return invoke(MongoStoreContext.noopMetricsCollector(), method, args);
            });
    MongoJobStoreImpl claims = claims(metrics);
    if (pickup) assertTrue(claims.tryPickUpJob(id, NODE));
    else assertEquals(List.of(id), batch(claims));
    assertTrue(reported.get());
    assertEquals(JobStatus.RUNNING, store().getJobStatus(id));
  }

  private MongoJobStoreImpl failAndRemember(int failures) {
    MongoJobStoreImpl claims = claims();
    failure = Failure.LOST_REPLY;
    failedReleases = failures;
    var thrown = assertThrows(RatchetTransientStoreException.class, () -> batch(claims));
    assertSame(lost, thrown.getCause());
    assertEquals(List.of(releaseFailure), List.of(thrown.getSuppressed()));
    return claims;
  }

  private UUID save() {
    return store().save(newPendingJob()).getId();
  }

  private MongoCollection<Document> jobs() {
    return database().getCollection("scheduler_job");
  }

  private List<UUID> batch(MongoJobStoreImpl claims) {
    return claims.claimNextBatchOptimized(JobExecutionType.SINGLE, 10, NODE).stream()
        .map(JobClaimDto::id)
        .toList();
  }

  private static MongoSocketException socketFailure() {
    return new MongoSocketException("lost reply", new ServerAddress());
  }

  private MongoJobStoreImpl claims() {
    return claims(MongoStoreContext.noopMetricsCollector());
  }

  private MongoJobStoreImpl claims(MetricsCollector metrics) {
    return new MongoJobStoreImpl(
        wrap(database()),
        () -> {
          throw new AssertionError("Unexpected session");
        },
        RatchetOptions.defaults(),
        metrics);
  }

  private MongoDatabase wrap(MongoDatabase database) {
    return proxy(
        MongoDatabase.class,
        (proxy, method, args) -> {
          Object result = invoke(database, method, args);
          if (result instanceof MongoDatabase next) return wrap(next);
          if (result instanceof MongoCollection<?> collection && "scheduler_job".equals(args[0])) {
            return wrap(collection);
          }
          return result;
        });
  }

  private MongoCollection<?> wrap(MongoCollection<?> collection) {
    return proxy(
        MongoCollection.class,
        (proxy, method, args) -> {
          Invocation call = () -> invoke(collection, method, args);
          switch (method.getName()) {
            case "aggregate" -> {
              selections++;
              selection = (List<? extends Bson>) args[0];
            }
            case "find" -> {
              if (!args[0].toString().contains("claim_token")) break;
              failIf(Failure.READ_BACK);
              beforeFind.run();
            }
            case "updateOne" -> {
              beforePickup.run();
              Object result = call.run();
              failIf(Failure.LOST_REPLY);
              return result;
            }
            case "bulkWrite" -> {
              if (((BulkWriteOptions) args[1]).isOrdered()) {
                if (failedReleases > 0) {
                  failedReleases--;
                  throw releaseFailure;
                }
              } else {
                if (failure == Failure.LATE_WRITE) {
                  lateWrite = call;
                  failIf(Failure.LATE_WRITE);
                }
                try {
                  return call.run();
                } finally {
                  failIf(Failure.LOST_REPLY);
                }
              }
            }
          }
          Object result = call.run();
          return result instanceof MongoCollection<?> next ? wrap(next) : result;
        });
  }

  private void failIf(Failure fault) {
    if (failure == fault) {
      failure = null;
      throw lost;
    }
  }

  private interface Invocation {
    Object run() throws Throwable;
  }

  private static <T> T proxy(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }

  private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }
}
