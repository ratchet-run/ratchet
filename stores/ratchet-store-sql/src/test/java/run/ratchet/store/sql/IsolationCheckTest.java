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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceException;
import jakarta.persistence.Query;
import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import run.ratchet.api.RatchetOptions;
import run.ratchet.store.util.IsolationCheckFailedException;

class IsolationCheckTest {

  private EntityManager em;
  private Query query8;
  private Query query57;

  @BeforeEach
  void setUp() {
    em = mock(EntityManager.class);
    query8 = mock(Query.class);
    query57 = mock(Query.class);
    when(em.createNativeQuery("SELECT @@SESSION.transaction_isolation")).thenReturn(query8);
    when(em.createNativeQuery("SELECT @@SESSION.tx_isolation")).thenReturn(query57);
    when(em.createNativeQuery("SHOW transaction_isolation")).thenReturn(query8);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"READ-COMMITTED", "REPEATABLE-READ"})
  void acceptsEverySupportedIsolation(String actual) {
    when(query8.getSingleResult()).thenReturn(actual);
    IsolationCheck.verifySupported(
        em,
        "MySQL",
        List.of("SELECT @@SESSION.transaction_isolation"),
        List.of("READ-COMMITTED", "REPEATABLE-READ"),
        "fix",
        RatchetOptions.IsolationCheckMode.FAIL);
  }

  @Test
  void stillRejectsUnsupportedIsolation() {
    when(query8.getSingleResult()).thenReturn("SERIALIZABLE");
    assertThrows(
        IsolationCheckFailedException.class,
        () ->
            IsolationCheck.verifySupported(
                em,
                "MySQL",
                List.of("SELECT @@SESSION.transaction_isolation"),
                List.of("READ-COMMITTED", "REPEATABLE-READ"),
                "fix",
                RatchetOptions.IsolationCheckMode.FAIL));
  }

  @Test
  void verifyPassesOnExactMatch() {
    when(query8.getSingleResult()).thenReturn("READ-COMMITTED");
    IsolationCheck.verifyReadCommitted(
        em, "MySQL", List.of("SELECT @@SESSION.transaction_isolation"), "READ-COMMITTED", "fix");
    // No exception, no fall-through.
    verify(em).createNativeQuery("SELECT @@SESSION.transaction_isolation");
    verifyNoMoreInteractions(em);
  }

  @Test
  void verifyPassesOnNormalizedMatchAcrossPunctuation() {
    when(query8.getSingleResult()).thenReturn("read committed");
    IsolationCheck.verifyReadCommitted(
        em, "PostgreSQL", List.of("SHOW transaction_isolation"), "READ-COMMITTED", "fix");
  }

  @Test
  void verifyFallsBackToSecondQueryWhenFirstThrows() {
    when(query8.getSingleResult())
        .thenThrow(new PersistenceException("Unknown system variable 'transaction_isolation'"));
    when(query57.getSingleResult()).thenReturn("READ-COMMITTED");

    IsolationCheck.verifyReadCommitted(
        em,
        "MySQL",
        List.of("SELECT @@SESSION.transaction_isolation", "SELECT @@SESSION.tx_isolation"),
        "READ-COMMITTED",
        "fix");

    verify(em).createNativeQuery("SELECT @@SESSION.transaction_isolation");
    verify(em).createNativeQuery("SELECT @@SESSION.tx_isolation");
  }

  @Test
  void verifySkipsWhenAllQueriesThrow() {
    when(query8.getSingleResult()).thenThrow(new PersistenceException("boom"));
    when(query57.getSingleResult()).thenThrow(new PersistenceException("boom"));

    // Should not throw — detection failure is permissive.
    IsolationCheck.verifyReadCommitted(
        em,
        "MySQL",
        List.of("SELECT @@SESSION.transaction_isolation", "SELECT @@SESSION.tx_isolation"),
        "READ-COMMITTED",
        "fix");
  }

  @Test
  void verifyWarnsOnMismatchInWarnMode() {
    when(query8.getSingleResult()).thenReturn("REPEATABLE-READ");
    IsolationCheck.verifyReadCommitted(
        em,
        "MySQL",
        List.of("SELECT @@SESSION.transaction_isolation"),
        "READ-COMMITTED",
        "fix",
        RatchetOptions.IsolationCheckMode.WARN);
  }

  @Test
  void verifyThrowsOnMismatchInFailMode() {
    when(query8.getSingleResult()).thenReturn("SERIALIZABLE");

    IsolationCheckFailedException ex =
        assertThrows(
            IsolationCheckFailedException.class,
            () ->
                IsolationCheck.verifyReadCommitted(
                    em,
                    "PostgreSQL",
                    List.of("SHOW transaction_isolation"),
                    "READ-COMMITTED",
                    "use read committed"));

    String msg = ex.getMessage();
    Assertions.assertTrue(msg.contains("PostgreSQL"));
    Assertions.assertTrue(msg.contains("SERIALIZABLE"));
    Assertions.assertTrue(msg.contains("use read committed"));
  }

  @Test
  void verifySkipsCompletelyWhenDisabled() {
    IsolationCheck.verifyReadCommitted(
        em,
        "MySQL",
        List.of("SELECT @@SESSION.transaction_isolation"),
        "READ-COMMITTED",
        "fix",
        RatchetOptions.IsolationCheckMode.DISABLE);
    verify(em, Mockito.never()).createNativeQuery(anyString());
  }

  @Test
  void verifySkipsCompletelyWhenDisabledEvenInFailMode() {
    when(query8.getSingleResult()).thenReturn("SERIALIZABLE");
    IsolationCheck.verifyReadCommitted(
        em,
        "MySQL",
        List.of("SELECT @@SESSION.transaction_isolation"),
        "READ-COMMITTED",
        "fix",
        RatchetOptions.IsolationCheckMode.DISABLE);
  }

  @Test
  void verifySkipsWhenQueryReturnsNull() {
    when(query8.getSingleResult()).thenReturn(null);
    // Treat as detection failure → no throw, no warn.
    IsolationCheck.verifyReadCommitted(
        em, "MySQL", List.of("SELECT @@SESSION.transaction_isolation"), "READ-COMMITTED", "fix");
  }

  @Test
  void verifyHandlesNonStringResults() {
    // Some drivers return Boolean/Integer/etc. — toString() must work.
    when(query8.getSingleResult())
        .thenReturn(
            new Object() {
              @Override
              public String toString() {
                return "READ-COMMITTED";
              }
            });
    IsolationCheck.verifyReadCommitted(
        em, "MySQL", List.of("SELECT @@SESSION.transaction_isolation"), "READ-COMMITTED", "fix");
  }

  @ParameterizedTest
  @ValueSource(strings = {"READ-COMMITTED", " read   committed ", "REPEATABLE-READ"})
  void verifyValueAcceptsNormalizedSupportedValues(String actual) {
    assertDoesNotThrow(
        () ->
            IsolationCheck.verifyValue(
                "MySQL session isolation",
                "MySQL isolation level",
                actual,
                List.of("read committed", "repeatable read"),
                "fix",
                RatchetOptions.IsolationCheckMode.FAIL));
  }

  @Test
  void verifyValueFailsWithExistingMessage() {
    IsolationCheckFailedException failure =
        assertThrows(
            IsolationCheckFailedException.class,
            () ->
                IsolationCheck.verifyValue(
                    "SQL Server READ_COMMITTED_SNAPSHOT",
                    "SQL Server READ_COMMITTED_SNAPSHOT",
                    "off",
                    List.of("on"),
                    "enable row-versioning",
                    RatchetOptions.IsolationCheckMode.FAIL));

    assertEquals(
        "SQL Server READ_COMMITTED_SNAPSHOT is 'off' — Ratchet requires on. enable row-versioning",
        failure.getMessage());
  }

  @Test
  void verifyValueWarnsOnMismatch() {
    assertDoesNotThrow(
        () ->
            IsolationCheck.verifyValue(
                "SQL Server READ_COMMITTED_SNAPSHOT",
                "SQL Server READ_COMMITTED_SNAPSHOT",
                "off",
                List.of("on"),
                "fix",
                RatchetOptions.IsolationCheckMode.WARN));
  }

  @Test
  void verifyValueSkipsNull() {
    assertDoesNotThrow(
        () ->
            IsolationCheck.verifyValue(
                "SQL Server READ_COMMITTED_SNAPSHOT",
                "SQL Server READ_COMMITTED_SNAPSHOT",
                null,
                List.of("on"),
                "fix",
                RatchetOptions.IsolationCheckMode.FAIL));
  }

  @Test
  void verifyValueSkipsMismatchWhenDisabled() {
    assertDoesNotThrow(
        () ->
            IsolationCheck.verifyValue(
                "SQL Server READ_COMMITTED_SNAPSHOT",
                "SQL Server READ_COMMITTED_SNAPSHOT",
                "off",
                List.of("on"),
                "fix",
                RatchetOptions.IsolationCheckMode.DISABLE));
  }

  @Test
  void verifyValueHandlesNonStringResults() {
    assertDoesNotThrow(
        () ->
            IsolationCheck.verifyValue(
                "setting",
                "setting",
                Boolean.TRUE,
                List.of("true"),
                "fix",
                RatchetOptions.IsolationCheckMode.FAIL));
  }
}
