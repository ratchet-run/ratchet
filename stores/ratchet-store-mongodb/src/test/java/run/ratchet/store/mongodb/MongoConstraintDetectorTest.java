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
package run.ratchet.store.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoQueryException;
import com.mongodb.MongoSocketOpenException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.WriteError;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.bulk.WriteConcernError;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.store.BusinessKeyReservationConflictException;

class MongoConstraintDetectorTest {

  private static final ServerAddress SERVER_ADDRESS = new ServerAddress("localhost", 27017);

  private final MongoConstraintDetector detector = new MongoConstraintDetector();

  @Test
  void translatesReservationPrimaryKeyConflictToPreciseSignal() {
    MongoWriteException failure =
        writeException(
            11000,
            "E11000 duplicate key error collection: ratchet.scheduler_business_key_reservation"
                + " index: _id_ dup key: { _id: \"order-1\" }");
    MongoBusinessKeyReservations reservations = reservationsFailingWith(failure);

    BusinessKeyReservationConflictException thrown =
        assertThrows(
            BusinessKeyReservationConflictException.class,
            () -> reservations.reserveRecurring(null, "order-1", UUID.randomUUID()));

    assertSame(failure, thrown.getCause());
  }

  @Test
  void translatesReservationCommandConflictToPreciseSignal() {
    MongoCommandException failure =
        commandException(
            11000,
            "E11000 duplicate key error collection: ratchet.scheduler_business_key_reservation"
                + " index: _id_ dup key: { _id: \"order-1\" }");
    MongoBusinessKeyReservations reservations = reservationsFailingWith(failure);

    BusinessKeyReservationConflictException thrown =
        assertThrows(
            BusinessKeyReservationConflictException.class,
            () -> reservations.reserveRecurring(null, "order-1", UUID.randomUUID()));

    assertSame(failure, thrown.getCause());
  }

  @Test
  void preservesNonDuplicateReservationFailure() {
    MongoCommandException failure = commandException(112, "WriteConflict");
    MongoBusinessKeyReservations reservations = reservationsFailingWith(failure);

    assertSame(
        failure,
        assertThrows(
            MongoCommandException.class,
            () -> reservations.reserveRecurring(null, "order-1", UUID.randomUUID())));
  }

  private static MongoBusinessKeyReservations reservationsFailingWith(RuntimeException failure) {
    MongoCollection<?> collection =
        (MongoCollection<?>)
            Proxy.newProxyInstance(
                MongoCollection.class.getClassLoader(),
                new Class<?>[] {MongoCollection.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("insertOne")) {
                    throw failure;
                  }
                  throw new UnsupportedOperationException(method.getName());
                });
    MongoDatabase database =
        (MongoDatabase)
            Proxy.newProxyInstance(
                MongoDatabase.class.getClassLoader(),
                new Class<?>[] {MongoDatabase.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("getCollection")) {
                    return collection;
                  }
                  throw new UnsupportedOperationException(method.getName());
                });
    return new MongoBusinessKeyReservations(new MongoStoreContext(() -> null, database, null, 15));
  }

  @Test
  void detectsSocketFailures() {
    Exception wrapped =
        new RuntimeException("wrapper", new MongoSocketOpenException("socket", SERVER_ADDRESS));

    assertTrue(detector.isTransientConnectionFailure(wrapped));
  }

  @Test
  void detectsTimeoutFailuresDirectlyAndThroughCause() {
    MongoTimeoutException failure = new MongoTimeoutException("server selection timed out");

    assertTrue(detector.isTransientConnectionFailure(failure));
    assertTrue(detector.isTransientConnectionFailure(new RuntimeException("wrapper", failure)));
  }

  @Test
  void detectsNodeRecoveringFailures() {
    BsonDocument response = new BsonDocument("ok", new BsonInt32(0));
    Exception wrapped =
        new RuntimeException(
            "wrapper", new MongoNodeIsRecoveringException(response, SERVER_ADDRESS));

    assertTrue(detector.isTransientConnectionFailure(wrapped));
  }

  @Test
  void detectsRetryableWriteLabel() {
    MongoException mongoException = new MongoException("retryable");
    mongoException.addLabel("RetryableWriteError");

    assertTrue(detector.isTransientConnectionFailure(mongoException));
  }

  /** No longer primary, starting or stopping, no majority to read from, and writes blocked. */
  @ParameterizedTest
  @ValueSource(ints = {10107, 13435, 10058, 189, 11600, 11602, 13436, 91, 134, 371})
  void detectsAServerThatRefusesTheOperation(int code) {
    MongoCommandException refused = commandException(code, "refused");

    assertTrue(detector.isTransientConnectionFailure(refused));
    // A find reports the same refusal in its own exception type, without a retry label.
    assertTrue(
        detector.isTransientConnectionFailure(
            new MongoQueryException(refused.getResponse(), SERVER_ADDRESS)));
    assertTrue(detector.isTransientConnectionFailure(writeException(code, "refused")));
    assertTrue(
        detector.isTransientConnectionFailure(
            bulkException(
                List.of(new BulkWriteError(code, "refused", new BsonDocument(), 0)), null)));
    assertTrue(
        detector.isTransientConnectionFailure(
            bulkException(
                List.of(), new WriteConcernError(code, "refused", "refused", new BsonDocument()))));
  }

  /** Replicas that lag, replicas that are missing, a full disk and an unknown command. */
  @ParameterizedTest
  @ValueSource(ints = {64, 100, 14031, 59})
  void ignoresOtherServerErrors(int code) {
    assertFalse(detector.isTransientConnectionFailure(commandException(code, "other")));
    assertFalse(
        detector.isTransientConnectionFailure(
            bulkException(
                List.of(), new WriteConcernError(code, "other", "other", new BsonDocument()))));
  }

  @Test
  void ignoresNonRetryableMongoExceptions() {
    assertFalse(detector.isTransientConnectionFailure(new MongoException("plain")));
  }

  @Test
  void detectsDuplicateBusinessKeyIndex() {
    Exception wrapped =
        new RuntimeException(
            "mongo",
            new MongoWriteException(
                new WriteError(
                    11000,
                    "E11000 duplicate key error collection: ratchet.scheduler_job index:"
                        + " idx_job_active_business_key dup key: { business_key: \"order-1\" }",
                    new BsonDocument()),
                SERVER_ADDRESS));

    assertTrue(detector.isDuplicateKey(wrapped));
    assertEquals("idx_job_active_business_key", detector.constraintName(wrapped));
    assertTrue(detector.isDuplicateBusinessKey(wrapped));
  }

  @Test
  void ignoresOtherDuplicateIndexesForBusinessKey() {
    Exception wrapped =
        new RuntimeException(
            "mongo",
            new MongoWriteException(
                new WriteError(
                    11000,
                    "E11000 duplicate key error collection: ratchet.scheduler_job index:"
                        + " idx_job_idempotency_key dup key: { idempotency_key: \"same\" }",
                    new BsonDocument()),
                SERVER_ADDRESS));

    assertTrue(detector.isDuplicateKey(wrapped));
    assertFalse(detector.isDuplicateBusinessKey(wrapped));
  }

  @Test
  void detectsDuplicateKeyFromCommandException() {
    MongoCommandException commandException =
        commandException(
            11000,
            "E11000 duplicate key error collection: ratchet.scheduler_job index:"
                + " idx_job_idempotency_key dup key: { idempotency_key: \"same\" }");

    assertTrue(detector.isDuplicateKey(commandException));
    assertEquals("idx_job_idempotency_key", detector.constraintName(commandException));
    assertFalse(detector.isDuplicateBusinessKey(commandException));
  }

  @Test
  void detectsWriteConflictAsDeadlock() {
    assertTrue(detector.isDeadlock(commandException(112, "WriteConflict")));
  }

  @Test
  void detectsTransientTransactionLabelAsDeadlock() {
    MongoCommandException commandException = commandException(251, "NoSuchTransaction");
    commandException.addLabel("TransientTransactionError");

    assertTrue(detector.isDeadlock(commandException));
  }

  @Test
  void detectsWriteConflictFromWriteExceptionAsDeadlock() {
    assertTrue(detector.isDeadlock(writeException(112, "WriteConflict")));
  }

  @Test
  void ignoresNonDeadlockMongoCommandException() {
    assertFalse(detector.isDeadlock(commandException(50, "ExceededTimeLimit")));
  }

  @Test
  void parsesConstraintNameAtEndOfMessage() {
    MongoWriteException exception =
        writeException(
            11000,
            "E11000 duplicate key error collection: ratchet.scheduler_job index:"
                + " idx_job_active_business_key");

    assertEquals("idx_job_active_business_key", detector.constraintName(exception));
  }

  @Test
  void returnsNullWhenConstraintNameIsAbsent() {
    assertNull(detector.constraintName(writeException(11000, "duplicate key")));
  }

  private static MongoWriteException writeException(int code, String message) {
    return new MongoWriteException(
        new WriteError(code, message, new BsonDocument()), SERVER_ADDRESS);
  }

  private static MongoBulkWriteException bulkException(
      List<BulkWriteError> errors, WriteConcernError writeConcernError) {
    return new MongoBulkWriteException(
        BulkWriteResult.unacknowledged(), errors, writeConcernError, SERVER_ADDRESS, Set.of());
  }

  private static MongoCommandException commandException(int code, String message) {
    BsonDocument response =
        new BsonDocument("ok", new BsonInt32(0))
            .append("code", new BsonInt32(code))
            .append("errmsg", new BsonString(message));
    return new MongoCommandException(response, SERVER_ADDRESS);
  }
}
