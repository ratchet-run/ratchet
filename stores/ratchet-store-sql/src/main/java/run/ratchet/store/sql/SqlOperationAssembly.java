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

import java.util.function.Function;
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
  private final Function<SqlJobCrudOperations, Strategies> strategies;

  public SqlOperationAssembly(
      AbstractSqlStoreContext context,
      SqlDialectCodec codec,
      SqlJobReadOperations reads,
      SqlCountScalars counts,
      SqlJobCrudOperations.Deletes deletes,
      SqlJobCrudOperations.Writes writes,
      SqlTagOperations tags,
      Function<SqlJobCrudOperations, Strategies> strategies) {
    this.strategies = strategies;
    this.context = context;
    this.codec = codec;
    this.tags = tags;
    this.jobs =
        new SqlJobCrudOperations(reads, new SqlJobCountOperations(counts), deletes, writes, tags);
  }

  public AbstractSqlStoreContext context() {
    return context;
  }

  public SqlDialectCodec codec() {
    return codec;
  }

  /** Dialect-specific parts used to assemble the runtime operations. */
  public record Strategies(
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
      SqlExtensionStatements extensionStatements) {}

  public SqlOperations assemble() {
    Strategies bound = strategies.apply(jobs);
    return new SqlOperations(
        jobs,
        bound.query(),
        bound.claims(),
        new SqlJobLifecycleOperations(
            bound.transitions(), bound.terminal(), bound.resetAndCancel(), bound.query()),
        new SqlPartitionOperations(context, codec, jobs, bound.batches()),
        bound.batches(),
        bound.locks(),
        bound.archives(),
        bound.auxiliary(),
        tags,
        bound.signals(),
        bound.recurring(),
        new SqlExtensionOperations(bound.extensionStatements()));
  }
}
