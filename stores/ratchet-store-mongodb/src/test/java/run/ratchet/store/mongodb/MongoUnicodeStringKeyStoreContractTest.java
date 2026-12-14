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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractUnicodeStringKeyStoreContract;

/** MongoDB contract test for Unicode string-key storage and lookup. */
class MongoUnicodeStringKeyStoreContractTest extends AbstractUnicodeStringKeyStoreContract {

  private static final MongoTestFixture fixture = new MongoTestFixture();

  @AfterAll
  static void closeFixture() {
    fixture.close();
  }

  @Test
  void nodeDeletionChecksTheCutoffAcrossTheWholeOwnerList() {
    verifyNodeDeletionCutoff();
  }

  @Test
  void checksLegacyKeysBeforeStartup() {
    fixture
        .database()
        .getCollection("scheduler_store_migration")
        .deleteOne(Filters.eq("_id", "strip-stored-keys-v1"));
    verifyStoredKeyPreflight(
        value ->
            fixture
                .database()
                .getCollection("scheduler_lock")
                .updateOne(Filters.eq("_id", "gate"), Updates.set("owner_node", value)),
        () -> MongoStoredKeyCheck.validate(fixture.database(), fixture::startSession));
  }

  @Test
  void bothChecksReadFromThePrimaryWithASecondaryConfigured() {
    var db = fixture.database();
    db.getCollection("scheduler_store_migration")
        .deleteOne(Filters.eq("_id", "strip-stored-keys-v1"));
    var secondary = db.withReadPreference(ReadPreference.secondary());
    record Find(String collection, String mode, String concern, boolean afterClusterTime) {}
    var reads = new ArrayList<Find>();
    var writes = new ArrayList<String>();
    var primaryChecks = new AtomicInteger();
    fixture.observeCommandEvents(
        event -> {
          if ("find".equals(event.getCommandName())) {
            var cmd = event.getCommand();
            // CommandStartedEvent's raw BSON is backed by a driver buffer reused after this
            // callback.
            reads.add(
                new Find(
                    cmd.getString("find").getValue(),
                    cmd.getDocument(
                            "$readPreference", new BsonDocument("mode", new BsonString("primary")))
                        .getString("mode")
                        .getValue(),
                    cmd.getDocument("readConcern").getString("level").getValue(),
                    cmd.getDocument("readConcern").isTimestamp("afterClusterTime")));
          }
          if ("update".equals(event.getCommandName())) {
            writes.add(
                event
                    .getCommand()
                    .getDocument("writeConcern", new BsonDocument())
                    .getString("w", new BsonString("unspecified"))
                    .getValue());
          }
          if ("hello".equals(event.getCommandName())) primaryChecks.incrementAndGet();
        },
        () -> {
          MongoStoredKeyCheck.validate(secondary, fixture::startSession);
          MongoStoredKeyCheck.validateOnce(secondary, fixture::startSession);
          return null;
        });
    assertTrue(primaryChecks.get() >= 4);
    assertTrue(
        reads.stream().anyMatch(find -> find.collection().equals("scheduler_store_migration")));
    assertEquals(List.of("majority"), writes);
    assertEquals(10, reads.stream().map(Find::collection).distinct().count());
    for (String collection : reads.stream().map(Find::collection).distinct().toList()) {
      var observed = reads.stream().filter(find -> find.collection().equals(collection)).toList();
      if (collection.equals("scheduler_store_migration")) {
        assertTrue(observed.stream().allMatch(find -> find.concern().equals("majority")));
      } else {
        assertEquals(
            2,
            observed.stream().filter(find -> find.concern().equals("local")).count(),
            collection);
        assertEquals(
            2,
            observed.stream()
                .filter(find -> find.concern().equals("majority") && find.afterClusterTime())
                .count(),
            collection);
      }
    }
    for (var find : reads) {
      assertTrue(
          find.mode().equals("primary") || find.mode().equals("primaryPreferred"), find.mode());
    }
  }

  @Test
  void tagReportCausallyFencesBothMajorityPassesWithPrimaryLocalReads() {
    var db = fixture.database();
    db.getCollection("scheduler_recurring_job")
        .insertOne(new Document("_id", "master").append("tags", List.of("gpu")));
    BsonTimestamp lastWrite;
    try (var writer = fixture.startSession()) {
      db.getCollection("scheduler_job")
          .withWriteConcern(WriteConcern.W1)
          .insertOne(writer, new Document("_id", "job").append("tags", List.of(" gpu")));
      lastWrite = writer.getOperationTime();
    }

    record Find(
        String collection,
        BsonBinary session,
        String mode,
        String concern,
        BsonTimestamp afterClusterTime) {}
    var finds = new ArrayList<Find>();
    var commands = new ArrayList<String>();
    var records = new ArrayList<String>();
    boolean review =
        fixture.observeCommandEvents(
            event -> {
              commands.add(event.getCommandName());
              if (!"find".equals(event.getCommandName())) return;
              var cmd = event.getCommand();
              var concern = cmd.getDocument("readConcern");
              finds.add(
                  new Find(
                      cmd.getString("find").getValue(),
                      cmd.getDocument("lsid").getBinary("id"),
                      cmd.getDocument(
                              "$readPreference",
                              new BsonDocument("mode", new BsonString("primary")))
                          .getString("mode")
                          .getValue(),
                      concern.getString("level").getValue(),
                      concern.getTimestamp("afterClusterTime", null)));
            },
            () ->
                MongoStoredKeyCheck.reportTags(
                    db.withReadPreference(ReadPreference.secondary()),
                    fixture::startSession,
                    new String[0],
                    records::add));

    assertEquals(
        List.of("local", "local", "majority", "majority", "majority", "majority"),
        finds.stream().map(Find::concern).toList());
    assertEquals(
        List.of(
            "scheduler_job",
            "scheduler_recurring_job",
            "scheduler_job",
            "scheduler_recurring_job",
            "scheduler_job",
            "scheduler_recurring_job"),
        finds.stream().map(Find::collection).toList());
    assertEquals(1, finds.stream().map(Find::session).distinct().count());
    for (var find : finds) {
      assertTrue(Set.of("primary", "primaryPreferred").contains(find.mode()), find.mode());
      if (find.concern().equals("majority")) {
        assertTrue(
            find.afterClusterTime() != null && find.afterClusterTime().compareTo(lastWrite) >= 0,
            find.toString());
      }
    }
    assertTrue(
        commands.stream().allMatch(Set.of("hello", "listCollections", "find")::contains),
        commands.toString());
    assertTrue(review);
    assertEquals(2, records.stream().filter(record -> record.startsWith("MEMBERSHIP\t")).count());
    assertEquals("REVIEW\tworker_filters_supplied=0", records.get(records.size() - 1));
  }

  @Test
  void tagReportWithholdsCleanWhenThePrimaryChanges() {
    var primary = mock(MongoDatabase.class, delegatesTo(fixture.database()));
    doReturn(primary).when(primary).withReadPreference(ReadPreference.primary());
    var hello = new Document("hello", 1);
    doReturn(
            new Document("isWritablePrimary", true).append("electionId", new ObjectId()),
            new Document("isWritablePrimary", true).append("electionId", new ObjectId()))
        .when(primary)
        .runCommand(hello, ReadPreference.primary());
    var records = new ArrayList<String>();

    var failure =
        assertThrows(
            IllegalStateException.class,
            () ->
                MongoStoredKeyCheck.reportTags(
                    primary, fixture::startSession, new String[0], records::add));

    assertEquals("MongoDB primary changed; rerun tag preflight", failure.getMessage());
    assertTrue(records.isEmpty(), records.toString());
  }

  @Override
  public JobStore store() {
    return fixture.store();
  }

  @Override
  public JobEntity newPendingJob() {
    return fixture.newPendingJob();
  }

  @Override
  public JobEntity newBatchParentJob() {
    return fixture.newBatchParentJob();
  }

  @Override
  public void cleanupStore() {
    fixture.cleanupStore();
  }
}
