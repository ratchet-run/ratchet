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
package run.ratchet.store.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mysql.cj.exceptions.CJCommunicationsException;
import jakarta.persistence.EntityManager;
import jakarta.persistence.OptimisticLockException;
import jakarta.persistence.PersistenceException;
import jakarta.persistence.Query;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;

class MysqlConstraintDetectorTest {

  private final MysqlConstraintDetector detector = new MysqlConstraintDetector();

  @Test
  void idempotencyInsertRejectsOverlongKeyBeforeSql() {
    var writes = new MysqlJobWriteOperations(new MysqlStoreContext(null, null), null, null);
    JobEntity job = new JobEntity();
    job.setIdempotencyKey("k".repeat(37));
    assertThrows(IllegalArgumentException.class, () -> writes.tryReserveIdempotencyKey(job, null));
  }

  @Test
  void idempotencyInsertBindsRawKeyAtTheWidthLimit() {
    EntityManager em = mock(EntityManager.class);
    Query query = mock(Query.class, RETURNS_SELF);
    when(em.createNativeQuery(anyString())).thenReturn(query);
    when(query.executeUpdate()).thenReturn(1);
    var writes = new MysqlJobWriteOperations(new MysqlStoreContext(em, null), null, null);
    String rawKey = " " + "k".repeat(34) + "é";
    JobEntity job = new JobEntity();
    job.setId(UUID.randomUUID());
    job.setIdempotencyKey(rawKey);

    assertTrue(writes.tryReserveIdempotencyKey(job, Timestamp.from(Instant.EPOCH)));

    verify(query).setParameter(1, rawKey);
  }

  @Test
  void idempotencyConflictReleasesSameCallBusinessReservationWithoutJobWrites() {
    EntityManager em = mock(EntityManager.class);
    Query cold = mock(Query.class, RETURNS_SELF);
    Query hot = mock(Query.class, RETURNS_SELF);
    Query business = mock(Query.class, RETURNS_SELF);
    Query idempotency = mock(Query.class, RETURNS_SELF);
    Query release = mock(Query.class, RETURNS_SELF);
    when(em.createNativeQuery(anyString())).thenReturn(cold, hot, business, idempotency, release);
    when(business.executeUpdate()).thenReturn(1);
    when(idempotency.executeUpdate()).thenReturn(0);
    MysqlStoreContext ctx = new MysqlStoreContext(em, null);
    MysqlJobWriteOperations writes =
        new MysqlJobWriteOperations(ctx, new MysqlBusinessKeyReservations(ctx), null);
    JobEntity job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    job.setBusinessKey("fresh-business-key");
    job.setIdempotencyKey(UUID.randomUUID().toString());

    DuplicateIdempotencyKeyException conflict =
        assertThrows(DuplicateIdempotencyKeyException.class, () -> writes.saveInsert(job));

    assertNull(conflict.getCause());
    assertEquals(job.getIdempotencyKey(), conflict.idempotencyKey());
    verify(release).executeUpdate();
    verify(cold, never()).executeUpdate();
    verify(hot, never()).executeUpdate();
    verify(em, times(5)).createNativeQuery(anyString());
  }

  @Test
  void reservationConflictWritesNothingForTheJob() {
    EntityManager em = mock(EntityManager.class);
    Query cold = mock(Query.class, RETURNS_SELF);
    Query hot = mock(Query.class, RETURNS_SELF);
    Query reserve = mock(Query.class, RETURNS_SELF);
    when(em.createNativeQuery(anyString())).thenReturn(cold, hot, reserve);
    when(reserve.executeUpdate()).thenReturn(0);
    MysqlStoreContext ctx = new MysqlStoreContext(em, null);
    MysqlJobWriteOperations writes =
        new MysqlJobWriteOperations(ctx, new MysqlBusinessKeyReservations(ctx), null);
    JobEntity job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    job.setBusinessKey("order-1");
    job.setIdempotencyKey(UUID.randomUUID().toString());

    BusinessKeyReservationConflictException thrown =
        assertThrows(BusinessKeyReservationConflictException.class, () -> writes.saveInsert(job));

    assertNull(thrown.getCause());
    verify(cold, never()).executeUpdate();
    verify(hot, never()).executeUpdate();
    verify(em, times(3)).createNativeQuery(anyString());
  }

  @Test
  void doesNotTranslateUnrelatedWriteFailureToReservationConflict() {
    RuntimeException failure = new RuntimeException("unrelated write failure");
    EntityManager em = mock(EntityManager.class);
    when(em.createNativeQuery(anyString())).thenThrow(failure);
    MysqlJobWriteOperations writes =
        new MysqlJobWriteOperations(new MysqlStoreContext(em, null), null, null);
    JobEntity job = new JobEntity();
    job.setBusinessKey("order-1");

    assertSame(failure, assertThrows(RuntimeException.class, () -> writes.saveInsert(job)));
  }

  @Test
  void extractsConstraintNameThroughWrappers() {
    Exception wrapped =
        new RuntimeException(
            "hibernate",
            new SQLException(
                "Duplicate entry 'abc' for key 'scheduler_business_key_reservation.PRIMARY'"));

    assertEquals("scheduler_business_key_reservation.PRIMARY", detector.constraintName(wrapped));
  }

  @Test
  void returnsNullWhenConstraintNameIsAbsent() {
    Exception wrapped =
        new RuntimeException("hibernate", new SQLException("Duplicate entry 'abc'"));

    assertNull(detector.constraintName(wrapped));
  }

  @Test
  void detectsDuplicateKeyThroughWrappers() {
    Exception wrapped =
        new RuntimeException(
            "hibernate", new SQLException("Duplicate entry 'abc' for key 'uq_job_key'"));

    assertTrue(detector.isDuplicateKey(wrapped));
  }

  @Test
  void ignoresNonDuplicateSqlExceptions() {
    Exception wrapped =
        new RuntimeException(
            "hibernate", new SQLException("Cannot delete or update a parent row", "23000"));

    assertFalse(detector.isDuplicateKey(wrapped));
  }

  @Test
  void detectsDuplicateBusinessKeyFromReservationConstraint() {
    Exception wrapped =
        new RuntimeException(
            "hibernate",
            new SQLException(
                "Duplicate entry 'order-1' for key 'scheduler_business_key_reservation.PRIMARY'"));

    assertTrue(detector.isDuplicateBusinessKey(wrapped));
  }

  @Test
  void ignoresDuplicateKeyFromOtherConstraintAsBusinessKey() {
    Exception wrapped =
        new RuntimeException(
            "hibernate", new SQLException("Duplicate entry 'abc' for key 'uq_job_key'"));

    assertFalse(detector.isDuplicateBusinessKey(wrapped));
  }

  @Test
  void detectsDeadlockByErrorCodeThroughWrappers() {
    Exception wrapped =
        new RuntimeException(
            "hibernate", new SQLException("transaction rolled back", "40001", 1213));

    assertTrue(detector.isDeadlock(wrapped));
  }

  @Test
  void detectsSnapshotIsolationByErrorCodeThroughWrappers() {
    assertTrue(detector.isDeadlock(snapshotFailure()));
  }

  @Test
  void detectsSnapshotIsolationByMessage() {
    Exception failure =
        new PersistenceException("Record has changed since last read in table 'scheduler_job'");

    assertTrue(detector.isDeadlock(failure));
  }

  @Test
  void ignoresUnrelatedGeneralSqlError() {
    assertFalse(detector.isDeadlock(new SQLException("Data too long", "HY000", 1406)));
  }

  @Test
  void translatesSnapshotIsolationAndPreservesOriginalCause() {
    var context = new MysqlStoreContext(null, null);
    var failure = snapshotFailure();

    var translated = context.translateTransientStoreException("update recurring", failure);

    assertInstanceOf(RatchetTransientStoreException.class, translated);
    assertSame(failure, translated.getCause());
  }

  private static OptimisticLockException snapshotFailure() {
    return new OptimisticLockException(
        new PersistenceException(new SQLException("transaction rolled back", "HY000", 1020)));
  }

  @Test
  void detectsLockWaitTimeoutByMessageThroughWrappers() {
    Exception wrapped =
        new RuntimeException(
            "hibernate",
            new SQLException("Lock wait timeout exceeded; try restarting transaction"));

    assertTrue(detector.isDeadlock(wrapped));
  }

  @Test
  void ignoresNonDeadlockSqlExceptions() {
    Exception wrapped = new RuntimeException("hibernate", new SQLException("syntax", "42000"));

    assertFalse(detector.isDeadlock(wrapped));
  }

  @Test
  void detectsSqlState08PrefixThroughWrappers() {
    assertTrue(detector.isTransientConnectionFailure(wrappedSqlState("08S01")));
    assertTrue(detector.isTransientConnectionFailure(wrappedSqlState("08P01")));
    assertTrue(detector.isTransientConnectionFailure(wrappedSqlState("08999")));
  }

  @Test
  void ignoresSqlStatesThatDoNotStartWith08() {
    assertFalse(detector.isTransientConnectionFailure(wrappedSqlState("00801")));
  }

  @Test
  void detectsMySqlConnectionErrorCodeThroughWrappers() {
    Exception wrapped =
        new RuntimeException("hibernate", new SQLException("server gone away", "HY000", 2006));

    assertTrue(detector.isTransientConnectionFailure(wrapped));
  }

  @Test
  void detectsCommunicationsExceptionByClassNameThroughWrappers() {
    Exception wrapped = new RuntimeException("hibernate", new CJCommunicationsException("reset"));

    assertTrue(detector.isTransientConnectionFailure(wrapped));
  }

  @ParameterizedTest
  @CsvSource({
    "1290, true, The MySQL server is running with the --read-only option so it cannot execute this",
    "1290, true, The MySQL server is running with the --super-read-only option so it cannot execute",
    "1290, true, The MariaDB server is running with the --read-only option so it cannot execute",
    "1290, true, Der MySQL-Server läuft mit der Option --super-read-only und kann diese Anweisung",
    "1290, true, MySQL är startad med --super-read-only. Pga av detta kan du inte använda detta",
    "1290, true, MariaDB服务器使用--read-only选项运行，因此无法执行此语句",
    "1290, false, The MySQL server is running with the --secure-file-priv option so it cannot",
    "1290, false, Der MySQL-Server läuft mit der Option --secure-file-priv und kann diese Anweisung",
    "1290, false, ",
    "1836, true, Running in read-only mode",
    "1792, false, Cannot execute statement in a READ ONLY transaction.",
    "1036, false, Table 'scheduler_job' is read only"
  })
  void detectsAReadOnlyServer(int errorCode, boolean transientFailure, String message) {
    Exception wrapped =
        new RuntimeException("hibernate", new SQLException(message, "HY000", errorCode));

    assertEquals(transientFailure, detector.isTransientConnectionFailure(wrapped));
  }

  @Test
  void ignoresNonTransientSqlExceptions() {
    Exception wrapped = new RuntimeException("hibernate", new SQLException("syntax", "42000"));

    assertFalse(detector.isTransientConnectionFailure(wrapped));
  }

  private static Exception wrappedSqlState(String sqlState) {
    return new RuntimeException("jpa", new SQLException("connection lost", sqlState));
  }
}
