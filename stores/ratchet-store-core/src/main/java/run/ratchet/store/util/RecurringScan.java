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
package run.ratchet.store.util;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.spi.UnreadableRecurringJob;

/**
 * Looks at due recurring masters one by one for {@code RecurringJobStore.claimRecurringExecutions}.
 * It sets aside the masters that cannot be read and limits the work of one claim, so that bad
 * masters neither hide good ones nor keep the claim busy for long.
 */
public final class RecurringScan {
  /** One scan looks at no more than this many times the claim limit. */
  public static final int MAX_PAGES = 16;

  // This budget limits the scan, not the whole transaction.
  private static final long TIME_BUDGET_NANOS = TimeUnit.SECONDS.toNanos(5);

  private final int limit;
  private final Predicate<RecurringJobDefinition> accept;
  private final LongSupplier nanoTime;
  private final long start;
  private final List<RecurringJobDefinition> accepted = new ArrayList<>();
  private final List<UnreadableRecurringJob> unreadable = new ArrayList<>();
  private final Set<UUID> examined = new HashSet<>();
  private RecurringScanPosition last;

  public RecurringScan(int limit, Predicate<RecurringJobDefinition> accept) {
    this(limit, accept, System::nanoTime);
  }

  RecurringScan(int limit, Predicate<RecurringJobDefinition> accept, LongSupplier nanoTime) {
    this.limit = limit;
    this.accept = accept;
    this.nanoTime = nanoTime;
    start = nanoTime.getAsLong();
  }

  /**
   * Looks at one due master. Returns whether the scan may look at another one.
   *
   * <p>The scan checks that this node can encrypt the child as well as decode the master. On
   * failure, {@link StoredRecurringJob#unreadableCause} ranks the protected values as it does for
   * the list. An outage fails the scan. Any other failure sets this master aside.
   */
  public boolean examine(
      RecurringScanPosition position,
      String businessKey,
      Supplier<RecurringJobDefinition> decode,
      UnaryOperator<RuntimeException> rankSurfaces) {
    last = position;
    // An edit can move a master behind the scan position. Claiming it twice would fire it twice.
    if (!examined.add(position.id())) {
      return mayContinue();
    }
    RecurringJobDefinition definition;
    try {
      // A null payload would fail the child insert and roll back the other schedules in this poll.
      // Decoded refuses it, as it does for the list readers, so both give the same verdict.
      definition = new StoredRecurringJob.Decoded(decode.get()).definition();
      // The child may need encryption even when there was nothing to decrypt.
      JobEncryption.activeFor(definition.encryptedPayload());
    } catch (RuntimeException e) {
      unreadable.add(
          new UnreadableRecurringJob(
              position.id(), businessKey, StoredRecurringJob.unreadableCause(e, rankSurfaces)));
      return mayContinue();
    }
    if (accept.test(definition)) {
      accepted.add(definition);
    }
    return mayContinue();
  }

  /** Whether the limits of this scan allow another page or another master. */
  public boolean mayContinue() {
    return accepted.size() < limit
        && examined.size() < (long) limit * MAX_PAGES
        && nanoTime.getAsLong() - start < TIME_BUDGET_NANOS;
  }

  /** The masters to claim, in claim order. */
  public List<RecurringJobDefinition> accepted() {
    return List.copyOf(accepted);
  }

  public int acceptedCount() {
    return accepted.size();
  }

  /**
   * Builds the result of the claim.
   *
   * @param sawEveryDueMaster false when there may be more due masters after the last examined one
   */
  public RecurringClaimScan result(List<RecurringClaim> claims, boolean sawEveryDueMaster) {
    return new RecurringClaimScan(
        claims, unreadable, sawEveryDueMaster || claims.size() >= limit ? null : last);
  }
}
