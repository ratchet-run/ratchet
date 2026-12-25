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

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.Collections;
import java.util.IdentityHashMap;
import run.ratchet.api.exception.EncryptionConfigurationException;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.store.spi.StoredRecurringJob;

/** Classifies failures while reading stored job data. */
public enum StoredDataFailure {
  /** No node can decode damaged data, data with a removed key or a value of the wrong type. */
  UNREADABLE,
  /** A newer Ratchet wrote the data. An upgraded node can read it. */
  NEWER_ENVELOPE,
  /** The store or key service is unavailable. The same read can work later. */
  OUTAGE,
  /**
   * Job reads rethrow other failures. Recurring reads mark the schedule as unreadable (see {@link
   * StoredRecurringJob#unreadableCause}).
   */
  OTHER;

  public static StoredDataFailure classify(Throwable failure) {
    return rank(failure).kind;
  }

  /**
   * Returns true when an outage, a newer envelope or damaged data is the worst cause. A removed key
   * or damaged ciphertext in another protected value of the same row would then rank worse, so the
   * reader checks those values before it decides. A removed key or damaged ciphertext already
   * decides the read, and any other failure is not about stored data.
   */
  public static boolean needsOtherFields(Throwable failure) {
    Rank rank = rank(failure);
    return rank == Rank.OUTAGE || rank == Rank.NEWER_ENVELOPE || rank == Rank.DAMAGE;
  }

  /**
   * Returns the failure that decides a read, ranked as {@link #classify} ranks causes. A candidate
   * that ranks worse wins and keeps {@code decided} as suppressed. Otherwise {@code decided} stays.
   */
  public static RuntimeException worse(RuntimeException decided, RuntimeException candidate) {
    if (candidate == null || rank(candidate).compareTo(rank(decided)) >= 0) return decided;
    candidate.addSuppressed(decided);
    return candidate;
  }

  private enum Rank {
    PERMANENT(UNREADABLE),
    OUTAGE(StoredDataFailure.OUTAGE),
    NEWER_ENVELOPE(StoredDataFailure.NEWER_ENVELOPE),
    DAMAGE(UNREADABLE),
    OTHER(StoredDataFailure.OTHER);

    private final StoredDataFailure kind;

    Rank(StoredDataFailure kind) {
      this.kind = kind;
    }
  }

  private static Rank rank(Throwable failure) {
    var visited = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    boolean unavailable = false;
    boolean newer = false;
    boolean damage = false;
    for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
      if (cause instanceof PayloadDecryptionException || cause instanceof KeyNotFoundException)
        return Rank.PERMANENT;
      unavailable |= cause instanceof KeyProviderUnavailableException;
      newer |= cause instanceof UnsupportedEnvelopeVersionException;
      damage |=
          cause instanceof EncryptionConfigurationException
              || cause instanceof IllegalArgumentException
              || cause instanceof ClassCastException;
    }
    if (isTransientStoreFailure(failure) || unavailable) return Rank.OUTAGE;
    if (newer) return Rank.NEWER_ENVELOPE;
    return damage ? Rank.DAMAGE : Rank.OTHER;
  }

  public static boolean isTransientStoreFailure(Throwable failure) {
    var visited = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
      if (cause instanceof RatchetTransientStoreException
          || cause instanceof SQLTransientException
          || cause instanceof SQLRecoverableException) return true;
      if (cause instanceof SQLException sql) {
        String state = sql.getSQLState();
        if (state != null && (state.startsWith("08") || state.startsWith("40"))) return true;
        if (isOracleConcurrencyFailure(state, sql.getErrorCode())) return true;
        // Hikari's closed-connection sentinel has no SQL state. It can replace the original
        // connection exception when Spring rolls back a failed completion transaction.
        if (state == null && "Connection is closed".equals(sql.getMessage())) return true;
      }
    }
    return false;
  }

  /**
   * Oracle reports a deadlock (ORA-00060) and a serialization failure (ORA-08177) outside SQLState
   * class 40. The same states also cover permanent errors, so the error code must match too.
   */
  private static boolean isOracleConcurrencyFailure(String state, int errorCode) {
    return "61000".equals(state) && errorCode == 60 || "72000".equals(state) && errorCode == 8177;
  }
}
