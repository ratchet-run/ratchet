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
package run.ratchet.ri.core.internal;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.ri.core.CompletionReads;
import run.ratchet.ri.core.WorkflowConditionEvaluator;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;

class CompletionPlanningReadsTest {
  private final JobStore jobs = mock(JobStore.class);
  private final WorkflowConditionStore conditions = mock(WorkflowConditionStore.class);
  private final TransactionalCompletionStore transactional =
      mock(TransactionalCompletionStore.class);
  private final WorkflowConditionEvaluator evaluator = mock(WorkflowConditionEvaluator.class);
  private final WorkflowScheduler scheduler =
      new WorkflowScheduler(
          jobs, jobs, jobs, null, conditions, evaluator, Clock.systemUTC(), null, null);

  private JobEntity job(JobExecutionType type) {
    JobEntity job = new JobEntity();
    job.setId(UUID.randomUUID());
    job.setJobType(type);
    job.setStatus(JobStatus.SUCCEEDED);
    return job;
  }

  @Test
  void transactionalReleaseReadsStoredJobInsideCompletion() {
    JobEntity parent = job(JobExecutionType.SINGLE);
    JobEntity child = job(JobExecutionType.CHAIN_STEP);
    child.setStatus(JobStatus.PENDING);
    child.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
    when(transactional.findDependantMetadataForCompletion(eq(parent.getId()), anyInt(), eq(0)))
        .thenReturn(List.of(JobMetadata.copyOf(child)));
    when(transactional.findStoredJobForCompletion(child.getId()))
        .thenReturn(Optional.of(new StoredJob.Decoded(child)));
    var plan =
        scheduler.planCompletion(parent, false, null, CompletionReads.transactional(transactional));
    assertEquals(child.getId(), plan.dependencies().get(0).jobId());
    verify(transactional).findStoredJobForCompletion(child.getId());
    verifyNoInteractions(jobs, conditions);
  }

  @Test
  void explicitViewSuppliesConditionsChildrenDependantsAndAncestors() {
    JobEntity parent = job(JobExecutionType.CHAIN_STEP);
    JobEntity root = job(JobExecutionType.SINGLE);
    parent.setDependsOn(root.getId());
    JobEntity child = job(JobExecutionType.WORKFLOW_BRANCH);
    child.setStatus(JobStatus.PENDING);
    WorkflowConditionEntity condition = new WorkflowConditionEntity();
    condition.setId(UUID.randomUUID());
    condition.setChildJobId(child.getId());
    when(transactional.findConditionsForCompletion(parent.getId())).thenReturn(List.of(condition));
    when(transactional.findMetadataByIdsForCompletion(List.of(child.getId())))
        .thenReturn(List.of(JobMetadata.copyOf(child)));
    when(transactional.findDependantMetadataForCompletion(eq(parent.getId()), anyInt(), anyInt()))
        .thenReturn(List.of());
    when(transactional.findMetadataByIdsForCompletion(List.of(root.getId())))
        .thenReturn(List.of(JobMetadata.copyOf(root)));
    var plan =
        scheduler.planCompletion(parent, false, null, CompletionReads.transactional(transactional));
    assertEquals(1, plan.dependencies().size());
    assertEquals(JobStatus.CANCELED, plan.dependencies().get(0).status());
    verify(transactional).findMetadataByIdsForCompletion(List.of(child.getId()));
    verify(transactional).findMetadataByIdsForCompletion(List.of(root.getId()));
    verifyNoInteractions(jobs, conditions);
  }

  @Test
  void oldOverloadsKeepPlainReadBehavior() {
    JobEntity parent = job(JobExecutionType.SINGLE);
    when(conditions.findConditionsByParentJobId(parent.getId())).thenReturn(List.of());
    when(jobs.findDependantMetadata(eq(parent.getId()), anyInt(), anyInt())).thenReturn(List.of());
    scheduler.planCompletion(parent, false);
    scheduler.planCompletion(parent, false, "combined");
    verify(conditions, times(2)).findConditionsByParentJobId(parent.getId());
    verify(jobs, times(2)).findDependantMetadata(eq(parent.getId()), anyInt(), eq(0));
    verifyNoInteractions(transactional);
  }

  @Test
  void canceledDescendantsAndRootUseExplicitView() {
    JobEntity parent = job(JobExecutionType.CHAIN_STEP);
    JobEntity child = job(JobExecutionType.CHAIN_STEP);
    child.setStatus(JobStatus.PENDING);
    parent.setDependsOn(UUID.randomUUID());
    when(transactional.findMetadataByIdsForCompletion(List.of(parent.getDependsOn())))
        .thenReturn(List.of());
    when(transactional.findDependantMetadataForCompletion(eq(parent.getId()), anyInt(), anyInt()))
        .thenReturn(List.of(JobMetadata.copyOf(child)));
    when(transactional.findDependantMetadataForCompletion(eq(child.getId()), anyInt(), anyInt()))
        .thenReturn(List.of());
    var plan =
        scheduler.planCompletion(parent, true, null, CompletionReads.transactional(transactional));
    assertEquals(JobStatus.CANCELED, plan.dependencies().get(0).status());
    verify(transactional).findMetadataByIdsForCompletion(List.of(parent.getDependsOn()));
    verifyNoInteractions(jobs, conditions);
  }
}
