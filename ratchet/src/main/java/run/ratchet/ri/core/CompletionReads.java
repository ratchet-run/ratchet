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
package run.ratchet.ri.core;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/** Internal, explicitly selected read view for completion planning. */
public interface CompletionReads {
  Optional<JobMetadata> findById(UUID id);

  List<JobMetadata> findByIds(List<UUID> ids);

  List<JobMetadata> findDependants(UUID parentId, int limit, int offset);

  Optional<StoredJob> findStoredJob(UUID id);

  List<WorkflowConditionEntity> findConditionsByParentJobId(UUID parentId);

  static CompletionReads plain(JobCrudStore jobs, WorkflowConditionStore conditions) {
    return new CompletionReads() {
      public Optional<JobMetadata> findById(UUID id) {
        // Walking to the chain root needs only the parent links.
        return jobs.findMetadataById(id);
      }

      public List<JobMetadata> findByIds(List<UUID> ids) {
        return jobs.findMetadataByIds(ids);
      }

      public List<JobMetadata> findDependants(UUID id, int limit, int offset) {
        return jobs.findDependantMetadata(id, limit, offset);
      }

      public Optional<StoredJob> findStoredJob(UUID id) {
        return jobs.findStoredJob(id);
      }

      public List<WorkflowConditionEntity> findConditionsByParentJobId(UUID id) {
        return conditions == null ? List.of() : conditions.findConditionsByParentJobId(id);
      }
    };
  }

  static CompletionReads transactional(TransactionalCompletionStore store) {
    return new CompletionReads() {
      public Optional<JobMetadata> findById(UUID id) {
        return store.findMetadataByIdsForCompletion(List.of(id)).stream().findFirst();
      }

      public List<JobMetadata> findByIds(List<UUID> ids) {
        return store.findMetadataByIdsForCompletion(ids);
      }

      public List<JobMetadata> findDependants(UUID id, int limit, int offset) {
        return store.findDependantMetadataForCompletion(id, limit, offset);
      }

      public Optional<StoredJob> findStoredJob(UUID id) {
        return store.findStoredJobForCompletion(id);
      }

      public List<WorkflowConditionEntity> findConditionsByParentJobId(UUID id) {
        return store.findConditionsForCompletion(id);
      }
    };
  }
}
