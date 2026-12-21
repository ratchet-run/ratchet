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

import jakarta.json.JsonException;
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
import run.ratchet.api.exception.PayloadEncryptionException;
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
   * <p>When the decode failure is an outage, a newer envelope or damaged data ({@link
   * StoredDataFailure#needsOtherFields}), {@code rankSurfaces} reads the other protected values of
   * the master and returns the worst failure ({@link StoredDataFailure#worse}). The verdict then
   * does not depend on which value was read first, and it matches the verdict of {@link
   * StoredRecurringJob#read} for the same master.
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
      RuntimeException failure = StoredDataFailure.needsOtherFields(e) ? rankSurfaces.apply(e) : e;
      if (!setsAside(failure)) {
        throw failure;
      }
      unreadable.add(new UnreadableRecurringJob(position.id(), businessKey, failure));
      return mayContinue();
    }
    if (accept.test(definition)) {
      accepted.add(definition);
    }
    return mayContinue();
  }

  /**
   * Whether the failure comes from the stored values of this one master, so that the scan sets the
   * master aside and goes on. A key service outage affects the whole poll, and one failed call is
   * enough. The scan looks for it in the whole cause chain, as {@link StoredRecurringJob#read}
   * does. Any other failure also fails the poll.
   */
  private static boolean setsAside(RuntimeException failure) {
    return StoredDataFailure.classify(failure) != StoredDataFailure.OUTAGE
        && (failure instanceof PayloadEncryptionException
            || failure instanceof IllegalArgumentException
            || failure instanceof NullPointerException
            || failure instanceof ClassCastException
            || failure instanceof JsonException);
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
