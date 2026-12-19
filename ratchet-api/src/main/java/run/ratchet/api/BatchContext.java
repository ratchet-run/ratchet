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

import java.util.UUID;

/**
 * Immutable snapshot of batch execution progress, passed to progress hooks and workflow conditions.
 *
 * @param batchId UUIDv7 id of the batch parent job
 * @param totalItems total child jobs, or {@link #UNKNOWN_TOTAL} while a streaming submission is
 *     still adding items
 * @param completedItems successfully completed child jobs
 * @param failedItems failed child jobs
 * @see BatchBuilder#onProgress(SerializableConsumer)
 * @see WorkflowCondition#batchCustom(SerializablePredicate)
 */
public record BatchContext(UUID batchId, int totalItems, int completedItems, int failedItems) {

  /** The value of {@link #totalItems()} while a streaming submission is still adding items. */
  public static final int UNKNOWN_TOTAL = -1;

  /**
   * @return false while a streaming submission is still adding items, true from then on
   */
  public boolean isTotalKnown() {
    return totalItems != UNKNOWN_TOTAL;
  }

  /**
   * @return true if all items have been processed (completed + failed >= total); false while the
   *     total is unknown
   */
  public boolean isComplete() {
    return isTotalKnown() && (completedItems + failedItems) >= totalItems;
  }

  /**
   * @return completion percentage (0–100); returns 100 for an empty batch and 0 while the total is
   *     unknown
   */
  public int percentDone() {
    if (!isTotalKnown()) {
      return 0;
    }
    return totalItems == 0 ? 100 : (int) (completedItems * 100L / totalItems);
  }

  /**
   * @return ratio of successful to total processed items (0.0–1.0); returns 1.0 if none yet
   */
  public double successRate() {
    int processed = completedItems + failedItems;
    return processed == 0 ? 1.0 : (double) completedItems / processed;
  }
}
