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
package run.ratchet.store.dto;

import java.util.List;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;

/**
 * A new batch for one write. The parent and the callbacks have ids, because the other entities
 * refer to them. The store creates missing ids. Streaming batches start without children.
 */
public record BatchCreation(
    JobEntity parent,
    BatchEntity batch,
    List<JobEntity> callbacks,
    List<WorkflowConditionEntity> conditions,
    List<JobEntity> children) {}
