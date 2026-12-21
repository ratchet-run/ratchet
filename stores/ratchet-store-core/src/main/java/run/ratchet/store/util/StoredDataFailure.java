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

/** Classifies failures while reading stored job data. */
public enum StoredDataFailure {
  /** No node can decode damaged data, data with a removed key or a value of the wrong type. */
  UNREADABLE,
  /** A newer Ratchet wrote the data. An upgraded node can read it. */
  NEWER_ENVELOPE,
  /** The store or key service is unavailable. The same read can work later. */
  OUTAGE,
  /** Callers rethrow all other failures. */
  OTHER;

  public static StoredDataFailure classify(Throwable failure) {
    var visited = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    boolean unavailable = false;
    boolean newer = false;
    boolean unreadable = false;
    for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
      if (cause instanceof PayloadDecryptionException || cause instanceof KeyNotFoundException)
        return UNREADABLE;
      unavailable |= cause instanceof KeyProviderUnavailableException;
      newer |= cause instanceof UnsupportedEnvelopeVersionException;
      unreadable |=
          cause instanceof EncryptionConfigurationException
              || cause instanceof IllegalArgumentException
              || cause instanceof ClassCastException;
    }
    if (isTransientStoreFailure(failure) || unavailable) return OUTAGE;
    if (newer) return NEWER_ENVELOPE;
    return unreadable ? UNREADABLE : OTHER;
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
        // Hikari's closed-connection sentinel has no SQL state. It can replace the original
        // connection exception when Spring rolls back a failed completion transaction.
        if (state == null && "Connection is closed".equals(sql.getMessage())) return true;
      }
    }
    return false;
  }
}
