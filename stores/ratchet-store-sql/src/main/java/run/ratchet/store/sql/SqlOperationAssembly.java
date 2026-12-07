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
package run.ratchet.store.sql;

import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobClaimStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.SignalStore;

/** Builds the shared operation objects around one dialect's strategies. */
public final class SqlOperationAssembly {
  private final AbstractSqlStoreContext context;
  private final SqlDialectCodec codec;
  private final SqlTagOperations tags;
  private final SqlJobCrudOperations jobs;

  public SqlOperationAssembly(
      AbstractSqlStoreContext context,
      SqlDialectCodec codec,
      SqlJobReadOperations reads,
      SqlCountScalars counts,
      SqlJobCrudOperations.Deletes deletes,
      SqlJobCrudOperations.Writes writes,
      SqlTagOperations tags) {
    this.context = context;
    this.codec = codec;
    this.tags = tags;
    this.jobs =
        new SqlJobCrudOperations(reads, new SqlJobCountOperations(counts), deletes, writes, tags);
  }

  /** MySQL and Oracle use the same job operations for claims, archives and partitions. */
  public SqlJobCrudOperations jobs() {
    return jobs;
  }

  public SqlOperations assemble(
      SqlOperations.Queries query,
      BatchStore batches,
      JobClaimStore claims,
      SqlJobLifecycleOperations.StatusTransitions transitions,
      SqlJobLifecycleOperations.Terminal terminal,
      SqlJobResetAndTagCancellation resetAndCancel,
      SqlOperations.NodeLocks locks,
      ArchiveStore archives,
      SqlOperations.Auxiliary auxiliary,
      SignalStore signals,
      RecurringJobStore recurring,
      SqlExtensionStatements extensionStatements) {
    return new SqlOperations(
        jobs,
        query,
        claims,
        new SqlJobLifecycleOperations(transitions, terminal, resetAndCancel, query),
        new SqlPartitionOperations(context, codec, jobs, batches),
        batches,
        locks,
        archives,
        auxiliary,
        tags,
        signals,
        recurring,
        new SqlExtensionOperations(extensionStatements));
  }
}
