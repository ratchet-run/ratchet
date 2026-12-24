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
package run.ratchet.store.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Convert;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.store.converter.JobPayloadConverter;

/**
 * Batch job progress tracking.
 *
 * @see JobEntity for the parent batch job
 */
@Entity
@Table(name = "scheduler_batch")
public class BatchEntity {

  /**
   * Submission is still adding items, so the size is unknown. A real batch never reaches this size.
   */
  public static final int OPEN_TOTAL_ITEMS = Integer.MAX_VALUE;

  /** Recovery took over the batch because its submission stopped. The size stays unknown. */
  public static final int ABANDONED_TOTAL_ITEMS = Integer.MAX_VALUE - 1;

  @Id
  @Column(name = "batch_id")
  private UUID id;

  @Column(name = "total_items", nullable = false)
  private int totalItems;

  @Column(name = "completed_items", nullable = false)
  private int completedItems;

  @Column(name = "failed_items", nullable = false)
  private int failedItems;

  @Column(name = "child_run_time_ms", nullable = false)
  private long childRunTimeMs;

  @Column(name = "completion_processed")
  private Boolean completionProcessed = false;

  @Version
  @Column(name = "version")
  private Integer version;

  @Convert(converter = JobPayloadConverter.class)
  @Column(name = "progress_hook")
  private JobPayload progressHook;

  @Column(name = "reducer")
  private String reducer;

  @Column(name = "fold_claimed_at")
  private Instant foldClaimedAt;

  @Column(name = "partition_set_id")
  private UUID partitionSetId;

  @Column(name = "generation")
  private Integer generation;

  public UUID getPartitionSetId() {
    return partitionSetId;
  }

  public void setPartitionSetId(UUID partitionSetId) {
    this.partitionSetId = partitionSetId;
  }

  public Integer getGeneration() {
    return generation;
  }

  public void setGeneration(Integer generation) {
    this.generation = generation;
  }

  public String getReducer() {
    return reducer;
  }

  public void setReducer(String reducer) {
    this.reducer = reducer;
  }

  public Instant getFoldClaimedAt() {
    return foldClaimedAt;
  }

  public void setFoldClaimedAt(Instant foldClaimedAt) {
    this.foldClaimedAt = foldClaimedAt;
  }

  public UUID getId() {
    return id;
  }

  public void setId(UUID id) {
    this.id = id;
  }

  /** Returns whether the size is unknown: the batch is still being submitted, or was abandoned. */
  public boolean isOpen() {
    return totalItems >= ABANDONED_TOTAL_ITEMS;
  }

  public int getTotalItems() {
    return totalItems;
  }

  public void setTotalItems(int totalItems) {
    this.totalItems = totalItems;
  }

  public int getCompletedItems() {
    return completedItems;
  }

  public void setCompletedItems(int completedItems) {
    this.completedItems = completedItems;
  }

  public long getChildRunTimeMs() {
    return childRunTimeMs;
  }

  public void setChildRunTimeMs(long childRunTimeMs) {
    this.childRunTimeMs = childRunTimeMs;
  }

  public int getFailedItems() {
    return failedItems;
  }

  public void setFailedItems(int failedItems) {
    this.failedItems = failedItems;
  }

  public Boolean getCompletionProcessed() {
    return completionProcessed;
  }

  public void setCompletionProcessed(Boolean completionProcessed) {
    this.completionProcessed = completionProcessed;
  }

  public Integer getVersion() {
    return version;
  }

  public void setVersion(Integer version) {
    this.version = version;
  }

  public JobPayload getProgressHook() {
    return progressHook;
  }

  public void setProgressHook(JobPayload progressHook) {
    this.progressHook = progressHook;
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(id);
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    BatchEntity that = (BatchEntity) o;
    return Objects.equals(id, that.id);
  }
}
