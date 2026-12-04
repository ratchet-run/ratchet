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

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceException;
import java.util.List;
import java.util.Locale;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;
import run.ratchet.api.RatchetOptions;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.IsolationCheckFailedException;

/**
 * Verifies database session isolation and related settings against the values supported by a store.
 *
 * <p>Each store supplies its supported levels. MySQL supports READ COMMITTED and REPEATABLE READ;
 * other callers of {@link #verifyReadCommitted} retain their READ COMMITTED requirement. The check
 * runs at {@code @PostConstruct} time and either warns, fails, or skips according to {@link
 * RatchetOptions.StoreOptions#isolationCheckMode()}.
 *
 * <h2>Why per-store callers</h2>
 *
 * <p>This helper accepts the detection query and expected value as parameters because each database
 * vendor has a different syntax (and MySQL 5.7 vs 8.0 use different system variable names). Callers
 * pass a list of queries to try in order; the first non-throwing result wins. This allows the MySQL
 * caller to gracefully fall back from {@code @@SESSION.transaction_isolation} (8.0+) to
 * {@code @@SESSION.tx_isolation} (5.7) without any if/else branching here.
 *
 * <p>Critical correctness gotcha: the original {@code @@tx_isolation} system variable was
 * deprecated in MySQL 5.7.20 and removed in MySQL 8.0. Querying it on MySQL 8+ throws "Unknown
 * system variable 'tx_isolation'". An exception-swallowing isolation check would silently treat
 * that as "OK" — the exact opposite of what's intended. The fall-through query strategy here
 * preserves the spirit of "skip on detection failure" only if BOTH queries fail.
 */
public final class IsolationCheck {

  // Keep existing isolation-warning filters working after the helper moved modules.
  private static final Logger log = Logger.getLogger("run.ratchet.store.util.IsolationCheck");

  private IsolationCheck() {}

  /**
   * Verifies the database session isolation matches the expected value. Tries each query in order;
   * the first one that returns a non-null result is used. If all queries throw, the check is
   * skipped (treated as a detection failure, NOT a misconfiguration).
   *
   * @param em the JPA {@link EntityManager} used to issue native queries
   * @param dbName human-readable database name (e.g. "MySQL", "PostgreSQL") for log messages
   * @param queries one or more native SQL queries to try in order
   * @param expectedValueIgnoreCase the expected isolation value (case-insensitive match, e.g.
   *     "READ-COMMITTED" or "read committed")
   * @param remediation operator-facing fix instructions appended to the warning message
   * @throws IsolationCheckFailedException when fail mode is active and the actual value does not
   *     match
   */
  public static void verifyReadCommitted(
      EntityManager em,
      String dbName,
      List<String> queries,
      String expectedValueIgnoreCase,
      String remediation) {
    verifyReadCommitted(
        em,
        dbName,
        queries,
        expectedValueIgnoreCase,
        remediation,
        RatchetOptions.IsolationCheckMode.FAIL);
  }

  public static void verifyReadCommitted(
      EntityManager em,
      String dbName,
      List<String> queries,
      String expectedValueIgnoreCase,
      String remediation,
      RatchetOptions.IsolationCheckMode mode) {
    verifySupported(em, dbName, queries, List.of(expectedValueIgnoreCase), remediation, mode);
  }

  /** Verifies isolation against the levels supported by a particular store. */
  public static void verifySupported(
      EntityManager em,
      String dbName,
      List<String> queries,
      List<String> supportedValues,
      String remediation,
      RatchetOptions.IsolationCheckMode mode) {
    verify(
        em,
        dbName + " session isolation",
        dbName + " isolation level",
        queries,
        supportedValues,
        remediation,
        mode);
  }

  private static void verify(
      EntityManager em,
      String valueDescription,
      String checkDescription,
      List<String> queries,
      List<String> supportedValues,
      String remediation,
      RatchetOptions.IsolationCheckMode mode) {
    if (mode == RatchetOptions.IsolationCheckMode.DISABLE) {
      log.debugf("%s check disabled by RatchetOptions", checkDescription);
      return;
    }

    String actual = null;
    Exception lastFailure = null;
    for (String query : queries) {
      try {
        Object result = NativeQueries.create(em, query).getSingleResult();
        actual = result != null ? result.toString() : null;
        if (actual != null) {
          break;
        }
      } catch (PersistenceException | IllegalStateException e) {
        lastFailure = e;
      }
    }

    if (actual == null) {
      // Detection failure across every query — be permissive (skip), but log at debug so
      // operators investigating mysterious behavior can find the trail.
      String reason = lastFailure != null ? lastFailure.getMessage() : "no result";
      if (lastFailure != null) {
        log.debugf(lastFailure, "Could not check %s: %s", checkDescription, reason);
      } else {
        log.debugf("Could not check %s: %s", checkDescription, reason);
      }
      return;
    }

    verifyValue(valueDescription, checkDescription, actual, supportedValues, remediation, mode);
  }

  /**
   * Verifies an already-read database value without issuing a query. A null value is treated as a
   * detection failure and skipped with a debug log.
   *
   * @param valueDescription human-readable value name used in mismatch messages
   * @param checkDescription human-readable check name used in debug messages
   * @param actualValue the probed value, or null if detection failed
   * @param supportedValues supported values, compared using isolation-value normalization
   * @param remediation operator-facing fix instructions
   * @param mode whether to fail, warn, or skip the check
   * @throws IsolationCheckFailedException if fail mode is active and an unsupported value is
   *     detected
   */
  public static void verifyValue(
      String valueDescription,
      String checkDescription,
      @Nullable Object actualValue,
      List<String> supportedValues,
      String remediation,
      RatchetOptions.IsolationCheckMode mode) {
    if (mode == RatchetOptions.IsolationCheckMode.DISABLE) {
      log.debugf("%s check disabled by RatchetOptions", checkDescription);
      return;
    }
    if (actualValue == null) {
      log.debugf("Could not check %s: no result", checkDescription);
      return;
    }

    String actual = actualValue.toString();
    String normalizedActual = normalize(actual);
    if (supportedValues.stream()
        .map(IsolationCheck::normalize)
        .noneMatch(normalizedActual::equals)) {
      String message =
          String.format(
              "%s is '%s' — Ratchet requires %s. %s",
              valueDescription, actual, String.join(" or ", supportedValues), remediation);
      if (mode == RatchetOptions.IsolationCheckMode.FAIL) {
        throw new IsolationCheckFailedException(message);
      }
      log.warn(message);
    }
  }

  /**
   * Normalizes an isolation value for comparison. Different databases use different separators
   * ({@code READ-COMMITTED} on MySQL, {@code read committed} on PostgreSQL); this collapses both to
   * the same canonical form so a single {@code expectedValue} parameter works.
   */
  private static String normalize(String s) {
    return s.toLowerCase(Locale.ROOT).replace('-', ' ').replaceAll("\\s+", " ").trim();
  }
}
