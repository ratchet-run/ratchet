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
package run.ratchet.store.sql.api;

import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.EventOutboxStore;
import run.ratchet.store.spi.JobAnalyticsStore;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.PartitionStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/** SQL store contract, including every capability supported by the four bundled SQL dialects. */
public interface SqlJobStore
    extends JobStore,
        RecurringJobStore,
        BatchStore,
        PartitionStore,
        WorkflowConditionStore,
        SignalStore,
        ResourcePermitStore,
        LockStore,
        ArchiveStore,
        JobQueryStore,
        JobAnalyticsStore,
        JobAuditStore,
        ClaimExecutionAuditStore,
        JobPropertyStore,
        JobStateStore,
        EventOutboxStore,
        TransactionalCompletionStore {}
