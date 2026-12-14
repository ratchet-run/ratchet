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

import static run.ratchet.store.entity.JobExecutionEntity.SHUTDOWN_RELEASE_ERROR_MESSAGE;
import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.PICKED_BY;

import java.util.UUID;
import java.util.function.ToIntFunction;
import run.ratchet.store.internal.NativeQueries;

/** Resets running jobs and invokes the installed dialect's tag cancellation strategy. */
public final class SqlJobResetAndTagCancellation {
  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final String resetOneTemplate;
  private final String resetAllTemplate;
  private final String closeExecutionsTemplate;
  private final ToIntFunction<String> cancelByTag;

  public SqlJobResetAndTagCancellation(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      String resetOneTemplate,
      String resetAllTemplate,
      String closeExecutionsTemplate,
      ToIntFunction<String> cancelByTag) {
    this.ctx = ctx;
    this.codec = codec;
    this.resetOneTemplate = resetOneTemplate;
    this.resetAllTemplate = resetAllTemplate;
    this.closeExecutionsTemplate = closeExecutionsTemplate;
    this.cancelByTag = cancelByTag;
  }

  public boolean resetRunningJob(UUID id, String nodeId, long expectedClaimSeq) {
    return ctx.timedStoreOperation(
            "reset_running_job",
            () -> {
              var owner = codec.exactTextKey(PICKED_BY, nodeId);
              var reset =
                  NativeQueries.create(ctx.em(), resetOneTemplate.formatted(owner.sql()))
                      .setParameter(1, codec.uuid(id));
              int claimSeqParameter = owner.bind(reset, 2);
              return reset.setParameter(claimSeqParameter, expectedClaimSeq).executeUpdate();
            },
            updated -> updated > 0 ? "updated" : "miss")
        > 0;
  }

  public int resetRunningJobs(String nodeId) {
    return ctx.timedStoreOperation(
        "reset_running_jobs",
        () -> {
          var owner = codec.exactTextKey(PICKED_BY, nodeId);
          var close =
              NativeQueries.create(ctx.em(), closeExecutionsTemplate.formatted(owner.sql()))
                  .setParameter(1, SHUTDOWN_RELEASE_ERROR_MESSAGE);
          owner.bind(close, 2);
          close.executeUpdate();
          var reset = NativeQueries.create(ctx.em(), resetAllTemplate.formatted(owner.sql()));
          owner.bind(reset, 1);
          return reset.executeUpdate();
        },
        updated -> updated > 0 ? "updated" : "miss");
  }

  public int cancelJobsByTag(String tag) {
    return ctx.timedStoreOperation(
        "cancel_jobs_by_tag",
        () -> cancelByTag.applyAsInt(tag),
        cancelled -> cancelled > 0 ? "updated" : "miss");
  }
}
