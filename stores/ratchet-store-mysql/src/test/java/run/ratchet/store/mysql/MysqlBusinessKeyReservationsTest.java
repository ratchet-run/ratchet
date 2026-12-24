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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static run.ratchet.store.util.BusinessKeyReservations.OWNER_TABLE_QUEUE;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.lang.reflect.Proxy;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;

class MysqlBusinessKeyReservationsTest {

  @Test
  void sweepLocksJobsBeforeHoldsAndDeletesThePageInOneStatement() {
    var em = mock(EntityManager.class);
    var first = UuidByteArrayConverter.toBytes(new UUID(0, 1));
    var busy = UuidByteArrayConverter.toBytes(new UUID(0, 2));
    var last = UuidByteArrayConverter.toBytes(new UUID(0, 3));
    var candidates = mock(Query.class, RETURNS_SELF);
    var present = mock(Query.class, RETURNS_SELF);
    var jobs = mock(Query.class, RETURNS_SELF);
    var holds = mock(Query.class, RETURNS_SELF);
    var delete = mock(Query.class, RETURNS_SELF);
    List<String> statements = new ArrayList<>();
    var queries = List.of(candidates, present, jobs, holds, delete);
    when(em.createNativeQuery(anyString()))
        .thenAnswer(
            call -> {
              statements.add(call.getArgument(0));
              return queries.get(statements.size() - 1);
            });
    var a = new Object[] {"a", first, 1};
    var b = new Object[] {"b", busy, 2};
    var c = new Object[] {"c", last, 3};
    when(candidates.getResultList()).thenReturn(List.of(c, b, a));
    when(present.getResultList()).thenReturn(List.of(first, busy, last));
    when(jobs.getResultList()).thenReturn(List.of(first, last));
    when(holds.getResultList()).thenReturn(List.of(a, c));
    when(delete.executeUpdate()).thenReturn(2);
    var reservations = new MysqlBusinessKeyReservations(new MysqlStoreContext(em, null));

    assertEquals(2, reservations.releaseBusinessKeyHolds(List.of("node")));
    assertEquals(5, statements.size());
    assertTrue(statements.get(2).contains("ORDER BY job_id FOR UPDATE SKIP LOCKED"));
    assertTrue(statements.get(3).contains("FORCE INDEX (PRIMARY)"));
    assertTrue(statements.get(3).contains("business_key IN (?,?)"));
    verify(holds).setParameter(1, "a");
    verify(holds).setParameter(2, "c");
    assertTrue(statements.get(4).contains("business_key IN (?,?)"));
    verify(delete).setParameter(1, "a");
    verify(delete).setParameter(2, "c");
  }

  @Test
  void tryReserveRejectsOverlongKeyBeforeSql() {
    MysqlBusinessKeyReservations reservations =
        new MysqlBusinessKeyReservations(new MysqlStoreContext(null, null));

    assertThrows(
        IllegalArgumentException.class,
        () ->
            reservations.tryReserve(
                "k".repeat(256),
                UUID.randomUUID(),
                MysqlBusinessKeyReservations.OWNER_TABLE_QUEUE));
  }

  @Test
  void tryReserveBindsRawKeyAtTheWidthLimit() {
    EntityManager em = mock(EntityManager.class);
    Query query = mock(Query.class, RETURNS_SELF);
    when(em.createNativeQuery(anyString())).thenReturn(query);
    when(query.executeUpdate()).thenReturn(1);
    var reservations = new MysqlBusinessKeyReservations(new MysqlStoreContext(em, null));
    String rawKey = " " + "k".repeat(253) + "é";

    assertTrue(
        reservations.tryReserve(
            rawKey, UUID.randomUUID(), MysqlBusinessKeyReservations.OWNER_TABLE_QUEUE));

    verify(query).setParameter(1, rawKey);
  }

  @Test
  void insertReservationRequiresBusinessKey() {
    MysqlBusinessKeyReservations reservations =
        new MysqlBusinessKeyReservations(new MysqlStoreContext(null, null));

    assertThrows(
        NullPointerException.class,
        () ->
            reservations.insertReservation(
                null,
                UUID.fromString("00000000-0000-0000-0000-000000000001"),
                MysqlBusinessKeyReservations.OWNER_TABLE_QUEUE));
  }

  @Test
  void bindInsertRequiresBusinessKeyBeforeBindingAnyParameters() {
    MysqlBusinessKeyReservations reservations =
        new MysqlBusinessKeyReservations(new MysqlStoreContext(null, null));
    JobEntity job = new JobEntity();
    job.setId(UUID.fromString("00000000-0000-0000-0000-000000000001"));
    job.setJobType(JobExecutionType.SINGLE);
    AtomicInteger parameterBindings = new AtomicInteger();
    Query query = queryCountingParameterBindings(parameterBindings);

    assertThrows(
        NullPointerException.class,
        () -> reservations.bindInsert(query, job, Timestamp.from(Instant.EPOCH)));
    assertEquals(0, parameterBindings.get());
  }

  @Test
  void deleteReservationsByOwnersDoesNothingForEmptyList() {
    AtomicInteger nativeQueries = new AtomicInteger();
    EntityManager em =
        (EntityManager)
            Proxy.newProxyInstance(
                EntityManager.class.getClassLoader(),
                new Class<?>[] {EntityManager.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("createNativeQuery")) {
                    nativeQueries.incrementAndGet();
                  }
                  throw new UnsupportedOperationException(method.getName());
                });
    MysqlBusinessKeyReservations reservations =
        new MysqlBusinessKeyReservations(new MysqlStoreContext(em, null));

    reservations.deleteReservationsByOwners(List.of(), OWNER_TABLE_QUEUE);

    assertEquals(0, nativeQueries.get());
  }

  @Test
  void deleteReservationsByOwnersBindsUuidBytes() {
    UUID first = UUID.fromString("00000000-0000-0000-0000-000000000001");
    UUID second = UUID.fromString("00000000-0000-0000-0000-000000000002");
    List<Object> boundValues = new ArrayList<>();
    AtomicInteger executeUpdates = new AtomicInteger();
    Query query =
        (Query)
            Proxy.newProxyInstance(
                Query.class.getClassLoader(),
                new Class<?>[] {Query.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("setHint")) return proxy;
                  if (method.getName().equals("setParameter")) {
                    boundValues.add(args[1]);
                    return proxy;
                  }
                  if (method.getName().equals("executeUpdate")) {
                    executeUpdates.incrementAndGet();
                    return 2;
                  }
                  throw new UnsupportedOperationException(method.getName());
                });
    List<String> sql = new ArrayList<>();
    EntityManager em =
        (EntityManager)
            Proxy.newProxyInstance(
                EntityManager.class.getClassLoader(),
                new Class<?>[] {EntityManager.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("createNativeQuery")) {
                    sql.add((String) args[0]);
                    return query;
                  }
                  throw new UnsupportedOperationException(method.getName());
                });
    MysqlBusinessKeyReservations reservations =
        new MysqlBusinessKeyReservations(new MysqlStoreContext(em, null));

    reservations.deleteReservationsByOwners(List.of(first, second), OWNER_TABLE_QUEUE);

    assertEquals(
        "DELETE FROM scheduler_business_key_reservation WHERE owner_job_id IN (?,?) AND owner_table"
            + " = ?",
        sql.get(0));
    assertArrayEquals(UuidByteArrayConverter.toBytes(first), (byte[]) boundValues.get(0));
    assertArrayEquals(UuidByteArrayConverter.toBytes(second), (byte[]) boundValues.get(1));
    assertEquals("QUEUE", boundValues.get(2));
    assertEquals(1, executeUpdates.get());
  }

  private static Query queryCountingParameterBindings(AtomicInteger parameterBindings) {
    return (Query)
        Proxy.newProxyInstance(
            Query.class.getClassLoader(),
            new Class<?>[] {Query.class},
            (proxy, method, args) -> {
              if (method.getName().equals("setHint")) return proxy;
              if (method.getName().equals("setParameter")) {
                parameterBindings.incrementAndGet();
                return proxy;
              }
              throw new UnsupportedOperationException(method.getName());
            });
  }
}
