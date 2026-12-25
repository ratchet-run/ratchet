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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import run.ratchet.api.exception.EncryptionConfigurationException;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;

class StoredDataFailureTest {
  @Test
  void permanentFailuresWinOverOutages() {
    for (Throwable failure :
        List.of(new KeyNotFoundException("removed"), new PayloadDecryptionException("damaged"))) {
      assertEquals(
          StoredDataFailure.UNREADABLE,
          StoredDataFailure.classify(new SQLTransientException(failure)));
    }
  }

  @Test
  void transientStoreFailuresWinOverInvalidValues() {
    for (Throwable failure :
        List.of(
            new RatchetTransientStoreException("retry"),
            new SQLTransientException(),
            new SQLRecoverableException(),
            new SQLException("lost", "08001"),
            new SQLException("rollback", "40001"),
            new SQLException("ORA-00060", "61000", 60),
            new SQLException("ORA-08177", "72000", 8177),
            new SQLException("Connection is closed"))) {
      var wrapped = new IllegalArgumentException(failure);
      assertTrue(StoredDataFailure.isTransientStoreFailure(wrapped));
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(wrapped));
    }
    assertFalse(
        StoredDataFailure.isTransientStoreFailure(
            new SQLException("Connection is closed", "22000")));
    for (SQLException permanent :
        List.of(
            new SQLException("ORA-00054", "61000", 54),
            new SQLException("ORA-01031", "72000", 1031),
            new SQLException("other vendor", "23000", 60),
            new SQLException("other vendor", "42000", 8177))) {
      assertFalse(StoredDataFailure.isTransientStoreFailure(permanent));
    }
    assertEquals(StoredDataFailure.OTHER, StoredDataFailure.classify(new SQLException("other")));
  }

  @Test
  void wrappedFailuresFollowPrecedence() {
    var newer = new UnsupportedEnvelopeVersionException(2, 1);
    assertEquals(
        StoredDataFailure.NEWER_ENVELOPE,
        StoredDataFailure.classify(new IllegalArgumentException(newer)));
    assertEquals(
        StoredDataFailure.OUTAGE,
        StoredDataFailure.classify(
            new IllegalArgumentException(new KeyProviderUnavailableException("offline", newer))));
    for (Throwable cause :
        List.of(
            new EncryptionConfigurationException("missing"),
            new ClassCastException(),
            new IllegalArgumentException())) {
      assertEquals(
          StoredDataFailure.UNREADABLE, StoredDataFailure.classify(new RuntimeException(cause)));
    }
  }

  @Test
  void everyStoredDataFailureButAPermanentOneNeedsTheOtherFields() {
    assertTrue(StoredDataFailure.needsOtherFields(new RuntimeException(new ClassCastException())));
    for (Throwable cause :
        List.of(
            new UnsupportedEnvelopeVersionException(2, 1),
            new SQLTransientException(),
            new KeyProviderUnavailableException("offline"))) {
      assertTrue(StoredDataFailure.needsOtherFields(new IllegalArgumentException(cause)));
    }
    assertFalse(StoredDataFailure.needsOtherFields(new RuntimeException()));
    for (Throwable cause :
        List.of(new KeyNotFoundException("removed"), new PayloadDecryptionException("damaged"))) {
      assertFalse(StoredDataFailure.needsOtherFields(new IllegalArgumentException(cause)));
    }
  }

  @Test
  void worseKeepsTheFirstFailureOnTiesAndSuppressesItOnlyWhenReplaced() {
    var ranks =
        List.<Supplier<RuntimeException>>of(
            () -> new KeyNotFoundException("removed"),
            () -> new KeyProviderUnavailableException("offline"),
            () -> new UnsupportedEnvelopeVersionException(2, 1),
            IllegalArgumentException::new,
            RuntimeException::new);
    for (int i = 0; i < ranks.size(); i++) {
      for (int j = 0; j < ranks.size(); j++) {
        var decided = ranks.get(i).get();
        var candidate = ranks.get(j).get();
        var result = StoredDataFailure.worse(decided, candidate);
        assertSame(j < i ? candidate : decided, result);
        assertEquals(0, decided.getSuppressed().length);
        assertEquals(j < i ? List.of(decided) : List.of(), List.of(candidate.getSuppressed()));
      }
    }
  }

  @Test
  void worseIgnoresANullCandidate() {
    var decided = new IllegalArgumentException();
    assertSame(decided, StoredDataFailure.worse(decided, null));
    assertEquals(0, decided.getSuppressed().length);
  }

  @Test
  void stopsAtCauseCycle() {
    var first = new RuntimeException();
    first.initCause(new RuntimeException(first));
    assertEquals(StoredDataFailure.OTHER, StoredDataFailure.classify(first));
  }
}
