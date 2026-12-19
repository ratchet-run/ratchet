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
package run.ratchet.testsuite.app;

import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test deployment helper used by batch integration tests to record processed items across the
 * Arquillian deployment boundary.
 *
 * <p>State is intentionally static because job execution happens inside the test deployment while
 * assertions run from the test runner. Batch tests must call {@link #reset()} from
 * {@code @BeforeEach}; these helpers are not safe for concurrently executed test methods that share
 * the same JVM/deployment.
 */
public class BatchItemProcessor {

  private static final Set<String> PROCESSED_ITEMS = ConcurrentHashMap.newKeySet();
  private static final AtomicInteger EXECUTION_COUNT = new AtomicInteger();
  private static final Queue<Integer> COUNTS_AT_BATCH_CALLBACK = new ConcurrentLinkedQueue<>();
  private static final String FAILING_ITEM = "s3";

  public static void process(String item) {
    EXECUTION_COUNT.incrementAndGet();
    PROCESSED_ITEMS.add(item);
  }

  /** Takes about 100 ms, so a batch of these items has a duration that is never zero. */
  public static void processSlowly(String item) {
    try {
      Thread.sleep(100);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
    process(item);
  }

  public static void failOnS3(String item) {
    PROCESSED_ITEMS.add(item);
    if (FAILING_ITEM.equals(item)) {
      throw new IllegalStateException("boom: " + item);
    }
  }

  public static void failOnBatchFailureItem(String item) {
    if ("fail".equals(item)) {
      FailingJob.execute();
    }
    process(item);
  }

  /** Batch callback that records how many items had been processed when it ran. */
  public static void recordBatchCallback() {
    COUNTS_AT_BATCH_CALLBACK.add(PROCESSED_ITEMS.size());
  }

  public static List<Integer> countsAtBatchCallback() {
    return List.copyOf(COUNTS_AT_BATCH_CALLBACK);
  }

  public static Set<String> processedItems() {
    return Set.copyOf(PROCESSED_ITEMS);
  }

  public static int processedCount() {
    return PROCESSED_ITEMS.size();
  }

  /** Counts calls to process, including repeated calls for the same item. */
  public static int executionCount() {
    return EXECUTION_COUNT.get();
  }

  /** Clears static test state before each batch test method. */
  public static void reset() {
    PROCESSED_ITEMS.clear();
    EXECUTION_COUNT.set(0);
    COUNTS_AT_BATCH_CALLBACK.clear();
  }
}
