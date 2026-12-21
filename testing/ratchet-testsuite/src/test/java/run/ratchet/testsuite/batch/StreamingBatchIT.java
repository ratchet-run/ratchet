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
package run.ratchet.testsuite.batch;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.enterprise.concurrent.ManagedExecutorService;
import jakarta.inject.Inject;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.naming.InitialContext;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import run.ratchet.api.BatchContext;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobStatus;
import run.ratchet.api.StreamingBatchContext;
import run.ratchet.ri.core.BatchService;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.testsuite.app.BatchCompletionTracker;
import run.ratchet.testsuite.app.BatchItemProcessor;
import run.ratchet.testsuite.app.TestDataManipulator;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.app.TestRuntimeConfig;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.JobAssertions;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

class StreamingBatchIT extends BaseRatchetIT {

  // Arquillian startup, DB container jitter, and scheduler polling all contribute to batch latency.
  private static final Duration BATCH_COMPLETION_TIMEOUT = Duration.ofSeconds(30);

  @Inject private TestJobService jobService;

  @Inject private JobCrudStore jobCrudStore;

  @Inject private BatchStore batchStore;

  @Inject private BatchService batchService;
  @Inject private TestDataManipulator dataManipulator;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(BatchItemProcessor.class, BatchCompletionTracker.class, TestJobService.class)
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @BeforeEach
  void resetTrackers() {
    BatchItemProcessor.reset();
    BatchCompletionTracker.reset();
  }

  @Test
  void duplicateIdempotencyKeyReturnsOriginalAndRunsChildrenOnce() {
    String key = UUID.randomUUID().toString();
    List<String> items = List.of("idempotent-s1", "idempotent-s2", "idempotent-s3");
    JobHandle original =
        jobService
            .<String>streamingBatch("idempotent-stream")
            .withIdempotencyKey(key)
            .fromStream(items.stream())
            .process(BatchItemProcessor::process)
            .withChunkSize(2)
            .start();

    JobAssertions.assertBatchSucceeded(jobCrudStore, original, BATCH_COMPLETION_TIMEOUT);

    AtomicBoolean closed = new AtomicBoolean();
    Stream<String> retryStream =
        items.stream()
            .peek(
                item -> {
                  throw new AssertionError("Duplicate stream must not be read");
                })
            .onClose(() -> closed.set(true));
    JobHandle duplicate =
        jobService
            .<String>streamingBatch("idempotent-stream-retry")
            .withIdempotencyKey(key)
            .fromStream(retryStream)
            .process(BatchItemProcessor::process)
            .withChunkSize(2)
            .start();

    assertEquals(original.id(), duplicate.id());
    assertTrue(closed.get());
    assertEquals(Set.copyOf(items), BatchItemProcessor.processedItems());
    assertEquals(items.size(), BatchItemProcessor.executionCount());
  }

  @Test
  void streamingBatch_shouldProcessAllItemsInChunks() {
    Stream<String> items = Stream.of("s1", "s2", "s3", "s4", "s5", "s6");
    List<StreamingBatchContext> progressSnapshots = new CopyOnWriteArrayList<>();

    JobHandle handle =
        jobService
            .<String>streamingBatch("streaming-test")
            .fromStream(items)
            .process(BatchItemProcessor::process)
            .withChunkSize(2)
            .onProgress(progressSnapshots::add)
            .start();

    JobAssertions.assertBatchSucceeded(jobCrudStore, handle, BATCH_COMPLETION_TIMEOUT);
    assertEquals(6, BatchItemProcessor.processedCount());
    assertEquals(Set.of("s1", "s2", "s3", "s4", "s5", "s6"), BatchItemProcessor.processedItems());

    assertEquals(
        3, progressSnapshots.size(), "Should report one streaming progress event per chunk");
    assertEquals(
        List.of(2, 4, 6),
        progressSnapshots.stream().map(StreamingBatchContext::processedItems).toList());
    assertEquals(
        List.of(1, 2, 3),
        progressSnapshots.stream().map(StreamingBatchContext::chunksInserted).toList());
  }

  @Test
  void streamingBatchWithPartialFinalChunk_shouldReportOneChunkForRemainingItems() {
    List<StreamingBatchContext> progressSnapshots = new CopyOnWriteArrayList<>();

    JobHandle handle =
        jobService
            .<String>streamingBatch("streaming-partial-final-chunk")
            .fromStream(Stream.of("s1", "s2", "s3"))
            .process(BatchItemProcessor::process)
            .withChunkSize(5)
            .onProgress(progressSnapshots::add)
            .start();

    JobAssertions.assertBatchSucceeded(jobCrudStore, handle, BATCH_COMPLETION_TIMEOUT);

    assertEquals(Set.of("s1", "s2", "s3"), BatchItemProcessor.processedItems());
    assertEquals(
        List.of(3), progressSnapshots.stream().map(StreamingBatchContext::processedItems).toList());
    assertEquals(
        List.of(1), progressSnapshots.stream().map(StreamingBatchContext::chunksInserted).toList());
  }

  @Test
  void streamingBatchWithMinimumChunkSize_shouldReportEachItemAsAChunk() {
    List<StreamingBatchContext> progressSnapshots = new CopyOnWriteArrayList<>();

    JobHandle handle =
        jobService
            .<String>streamingBatch("streaming-minimum-chunk-size")
            .fromStream(Stream.of("s1", "s2", "s3"))
            .process(BatchItemProcessor::process)
            .withChunkSize(1)
            .onProgress(progressSnapshots::add)
            .start();

    JobAssertions.assertBatchSucceeded(jobCrudStore, handle, BATCH_COMPLETION_TIMEOUT);

    assertEquals(Set.of("s1", "s2", "s3"), BatchItemProcessor.processedItems());
    assertEquals(
        List.of(1, 2, 3),
        progressSnapshots.stream().map(StreamingBatchContext::processedItems).toList());
    assertEquals(
        List.of(1, 2, 3),
        progressSnapshots.stream().map(StreamingBatchContext::chunksInserted).toList());
  }

  @Test
  void streamingBatchWithZeroChunkSize_shouldRejectBuilderConfiguration() {
    assertThrows(
        IllegalArgumentException.class,
        () -> jobService.<String>streamingBatch("streaming-invalid-chunk-size").withChunkSize(0));
  }

  @Test
  void streamingBatch_shouldFailWhenProcessorThrows() {
    Stream<String> items = Stream.of("s1", "s2", "s3", "s4");

    JobHandle handle =
        jobService
            .<String>streamingBatch("streaming-failure-test")
            .fromStream(items)
            .process(BatchItemProcessor::failOnS3)
            .withChunkSize(2)
            .start();

    JobAssertions.assertJobStatus(jobCrudStore, handle, JobStatus.FAILED);
    assertEquals(
        JobStatus.FAILED,
        jobCrudStore.getJobStatus(handle.id()),
        "A failed streaming child should fail the batch parent");
  }

  // MongoDB shows a batch while its stream is still being read. SQL hides it until the commit, so
  // there the same submissions must simply behave as one transaction.

  @Test
  void itemsThatFinishWhileTheStreamIsRead_shouldNotCompleteTheBatch() {
    AtomicReference<JobStatus> whileOpen = new AtomicReference<>();
    AtomicReference<UUID> batchId = new AtomicReference<>();

    JobHandle handle =
        jobService
            .<String>streamingBatch("streaming-open")
            .fromStream(
                itemsWithActionBefore(
                    3,
                    () -> {
                      if (showsOpenBatch()) {
                        awaitFinished(batchId.get(), 2);
                        awaitProgressReports(2);
                        batchService.recoverStuckBatches();
                        whileOpen.set(jobCrudStore.getJobStatus(batchId.get()));
                      }
                    }))
            .process(BatchItemProcessor::process)
            .withChunkSize(2)
            .onProgress(progress -> batchId.set(progress.batchId()))
            .onBatchProgress(BatchCompletionTracker::onProgress)
            .thenOnBatchSuccess(BatchItemProcessor::recordBatchCallback)
            .start();

    JobAssertions.assertBatchSucceeded(jobCrudStore, handle, BATCH_COMPLETION_TIMEOUT);
    await()
        .atMost(BATCH_COMPLETION_TIMEOUT)
        .until(() -> !BatchItemProcessor.countsAtBatchCallback().isEmpty());
    assertEquals(List.of(6), BatchItemProcessor.countsAtBatchCallback());
    BatchEntity batch = batchStore.findBatchById(handle.id()).orElseThrow();
    assertEquals(6, batch.getTotalItems());
    assertEquals(6, batch.getCompletedItems());

    awaitProgressReports(6);
    List<BatchContext> progress = BatchCompletionTracker.progressSnapshots();
    for (BatchContext context : progress) {
      assertTrue(!context.isTotalKnown() || context.totalItems() == 6, context.toString());
      assertEquals(
          context.isTotalKnown() && context.completedItems() == 6,
          context.isComplete(),
          context.toString());
    }
    if (showsOpenBatch()) {
      assertEquals(JobStatus.PENDING, whileOpen.get());
      assertTrue(progress.stream().anyMatch(context -> !context.isTotalKnown()));
    }
  }

  @Test
  void batchWhoseItemsAllFinishBeforeTheStreamEnds_shouldStillComplete() {
    AtomicReference<UUID> batchId = new AtomicReference<>();

    JobHandle handle =
        jobService
            .<String>streamingBatch("streaming-finished-before-end")
            .fromStream(
                Stream.of("a", "b", "last")
                    .filter(
                        item -> {
                          if (!"last".equals(item)) {
                            return true;
                          }
                          // Dropped from the stream, so both items end before the total is stored.
                          if (showsOpenBatch()) {
                            awaitFinished(batchId.get(), 2);
                          }
                          return false;
                        }))
            .process(BatchItemProcessor::process)
            .withChunkSize(1)
            .onProgress(progress -> batchId.set(progress.batchId()))
            .start();

    // Well inside the recovery interval, so the submission itself must run the check.
    JobAssertions.assertBatchSucceeded(jobCrudStore, handle, BATCH_COMPLETION_TIMEOUT);
    assertEquals(2, batchStore.findBatchById(handle.id()).orElseThrow().getTotalItems());
  }

  @Test
  void streamThatFailsPartWay_shouldLeaveNothingToRun() {
    assertFailedStreamLeavesNothingToRun(new IllegalStateException("source failed"));
  }

  @Test
  void streamThatFailsWithACheckedException_shouldLeaveNothingToRun() {
    assertFailedStreamLeavesNothingToRun(new IOException("source file went away"));
  }

  private void assertFailedStreamLeavesNothingToRun(Exception failure) {
    AtomicReference<UUID> batchId = new AtomicReference<>();

    Throwable thrown =
        assertThrows(
            Throwable.class,
            () ->
                jobService
                    .<String>streamingBatch("streaming-broken")
                    .fromStream(
                        itemsWithActionBefore(
                            3,
                            () -> {
                              if (showsOpenBatch()) {
                                awaitFinished(batchId.get(), 2);
                              }
                              StreamingBatchIT.<RuntimeException>sneak(failure);
                            }))
                    .process(BatchItemProcessor::process)
                    .withChunkSize(2)
                    .onProgress(progress -> batchId.set(progress.batchId()))
                    .thenOnBatchSuccess(BatchItemProcessor::recordBatchCallback)
                    .start());

    assertEquals(failure.getMessage(), thrown.getMessage());
    if (showsOpenBatch()) {
      assertEquals(JobStatus.CANCELED, jobCrudStore.getJobStatus(batchId.get()));
      assertTrue(
          jobCrudStore.findDependants(batchId.get(), 100, 0).stream()
              .allMatch(job -> job.getStatus().isTerminal()));
    } else {
      assertTrue(jobCrudStore.findById(batchId.get()).isEmpty());
      assertEquals(0, BatchItemProcessor.processedCount());
    }
    batchService.recoverStuckBatches();
    assertEquals(List.of(), BatchItemProcessor.countsAtBatchCallback());
  }

  @Test
  void closeFailureAfterEveryItemFinished_shouldKeepTheBatch() {
    AtomicReference<UUID> batchId = new AtomicReference<>();

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                jobService
                    .<String>streamingBatch("streaming-close-fails")
                    .fromStream(
                        Stream.of("a", "b")
                            .onClose(
                                () -> {
                                  if (showsOpenBatch()) {
                                    awaitFinished(batchId.get(), 2);
                                  }
                                  throw new IllegalStateException("close failed");
                                }))
                    .process(BatchItemProcessor::process)
                    .onProgress(progress -> batchId.set(progress.batchId()))
                    .thenOnBatchSuccess(BatchItemProcessor::recordBatchCallback)
                    .start());

    assertEquals("close failed", thrown.getMessage());
    if (showsOpenBatch()) {
      assertEquals(JobStatus.SUCCEEDED, jobCrudStore.getJobStatus(batchId.get()));
      await()
          .atMost(BATCH_COMPLETION_TIMEOUT)
          .until(() -> List.of(2).equals(BatchItemProcessor.countsAtBatchCallback()));
    } else {
      assertTrue(jobCrudStore.findById(batchId.get()).isEmpty());
    }
  }

  // SQL hides the batch until its submission commits, so nobody else can cancel it before that.
  @Test
  @DisabledIfSystemProperty(
      named = "ratchet.test.db.type",
      matches = "mysql|postgresql|oracle|sqlserver")
  void itemsWrittenAfterACancel_shouldNotRun() throws Exception {
    ManagedExecutorService executor =
        InitialContext.doLookup("java:comp/DefaultManagedExecutorService");
    AtomicReference<UUID> batchId = new AtomicReference<>();

    JobHandle handle =
        jobService
            .<String>streamingBatch("streaming-cancelled")
            .fromStream(
                itemsWithActionBefore(
                    4,
                    () -> {
                      awaitFinished(batchId.get(), 2);
                      // Another thread, so the cancel has committed before the stream goes on.
                      Future<Boolean> cancel =
                          executor.submit(() -> jobService.cancelJob(batchId.get()));
                      try {
                        assertTrue(cancel.get(30, TimeUnit.SECONDS));
                      } catch (Exception e) {
                        throw new IllegalStateException(e);
                      }
                    }))
            .process(BatchItemProcessor::process)
            .withChunkSize(2)
            .onProgress(progress -> batchId.set(progress.batchId()))
            .thenOnBatchSuccess(BatchItemProcessor::recordBatchCallback)
            .start();

    assertEquals(batchId.get(), handle.id());
    assertEquals(JobStatus.CANCELED, jobCrudStore.getJobStatus(handle.id()));
    assertEquals(Set.of("item-1", "item-2"), BatchItemProcessor.processedItems());
    assertEquals(2, batchStore.findBatchById(handle.id()).orElseThrow().getTotalItems());
    assertEquals(List.of(), BatchItemProcessor.countsAtBatchCallback());
  }

  @Test
  @DisabledIfSystemProperty(
      named = "ratchet.test.db.type",
      matches = "mysql|postgresql|oracle|sqlserver")
  void recoveryAfterLeaseExpiry_shouldStopTheSubmission() throws Exception {
    ManagedExecutorService executor =
        InitialContext.doLookup("java:comp/DefaultManagedExecutorService");
    AtomicReference<UUID> batchId = new AtomicReference<>();
    Stream<String> stream =
        itemsWithActionBefore(
            4,
            () -> {
              UUID id = batchId.get();
              awaitFinished(id, 2);
              try {
                executor.submit(() -> batchService.recoverStuckBatches()).get(30, TimeUnit.SECONDS);
                assertEquals(JobStatus.PENDING, jobCrudStore.getJobStatus(id));
                assertEquals(
                    BatchEntity.OPEN_TOTAL_ITEMS,
                    batchStore.findBatchById(id).orElseThrow().getTotalItems());
                dataManipulator.expireLease("batch-submit-" + id);
                executor.submit(() -> batchService.recoverStuckBatches()).get(30, TimeUnit.SECONDS);
                assertEquals(JobStatus.CANCELED, jobCrudStore.getJobStatus(id));
              } catch (Exception ex) {
                throw new IllegalStateException(ex);
              }
            });
    var failure =
        assertThrows(
            IllegalStateException.class,
            () ->
                jobService
                    .<String>streamingBatch("streaming-abandoned")
                    .fromStream(stream)
                    .process(BatchItemProcessor::process)
                    .withChunkSize(2)
                    .onProgress(progress -> batchId.set(progress.batchId()))
                    .thenOnBatchSuccess(BatchItemProcessor::recordBatchCallback)
                    .start());
    assertTrue(failure.getMessage().contains("5 minutes"));
    assertEquals(Set.of("item-1", "item-2"), BatchItemProcessor.processedItems());
    assertEquals(List.of(), BatchItemProcessor.countsAtBatchCallback());
    assertEquals(
        BatchEntity.ABANDONED_TOTAL_ITEMS,
        batchStore.findBatchById(batchId.get()).orElseThrow().getTotalItems());
  }

  private static boolean showsOpenBatch() {
    return "mongodb".equals(TestRuntimeConfig.dbType());
  }

  private int finishedItems(UUID batchId) {
    BatchEntity batch = batchStore.findBatchById(batchId).orElseThrow();
    return batch.getCompletedItems() + batch.getFailedItems();
  }

  /** An item is processed before its result is stored, so this waits for the stored count. */
  private void awaitFinished(UUID batchId, int items) {
    await().atMost(BATCH_COMPLETION_TIMEOUT).until(() -> finishedItems(batchId) == items);
  }

  private static void awaitProgressReports(int reports) {
    await()
        .atMost(BATCH_COMPLETION_TIMEOUT)
        .until(() -> BatchCompletionTracker.progressSnapshots().size() == reports);
  }

  /** Six items; the action runs just before the given item is handed to the submission. */
  private static Stream<String> itemsWithActionBefore(int position, Runnable action) {
    return IntStream.rangeClosed(1, 6)
        .mapToObj(
            i -> {
              if (i == position) {
                action.run();
              }
              return "item-" + i;
            });
  }

  @SuppressWarnings("unchecked")
  private static <E extends Throwable> void sneak(Throwable failure) throws E {
    throw (E) failure;
  }
}
