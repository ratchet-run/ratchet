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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.Test;

class MongoStoredOwnerReportTest {

  private static final Map<String, String> DOCUMENTS =
      Map.of(
          "scheduler_node", "{_id: 'node'}",
          "scheduler_lock", "{_id: ' node', owner_node: 'node'}",
          "scheduler_job", "{picked_by: ' node'}",
          "scheduler_job_execution", "{node_id: 'node'}",
          "scheduler_resource_permit", "{node_id: 'node'}",
          "scheduler_business_key_reservation", "{held_by_node: 'node'}",
          "scheduler_event_outbox", "{node_id: 'history-only'}");

  @Test
  void inventoriesBothNamespacesAndMongoOnlyReferenceLocations() {
    var fixture = new Fixture();
    DOCUMENTS.forEach(fixture::add);
    var output = new ArrayList<String>();

    assertTrue(
        MongoStoredKeyCheck.reportOwners(fixture.primary, () -> fixture.session, output::add));
    assertTrue(output.contains("OWNER\tNODE_ID\t\"node\"\t\"node\"\tdefinitions=1\treferences=4"));
    assertTrue(
        output.contains(
            "OWNER\tNODE_ID\t\"history-only\"\t\"history-only\"\tdefinitions=0\treferences=1"));
    assertTrue(
        output.contains("FIELD_COUNT\tNODE_ID\t\"\\u0020node\"\tscheduler_job.picked_by\t1"));
    assertTrue(
        output.contains(
            "OWNER\tLOCK_NAME\t\"\\u0020node\"\t\"node\"\tdefinitions=1\treferences=0"));
    assertEquals(2, output.stream().filter(row -> row.startsWith("COLLISION\tNODE_ID\t")).count());
    assertTrue(output.stream().noneMatch(row -> row.startsWith("COLLISION\tLOCK_NAME\t")));
    assertEquals("REVIEW", output.get(output.size() - 1));
  }

  @Test
  void refusesLegacyLayoutBeforePublishingAnyRecords() {
    var fixture = new Fixture();
    var oldCollections = new HashSet<>(DOCUMENTS.keySet());
    oldCollections.remove("scheduler_event_outbox");
    when(fixture.local.listCollectionNames(fixture.session).into(any())).thenReturn(oldCollections);
    var output = new ArrayList<String>();

    var failure =
        assertThrows(
            IllegalStateException.class,
            () ->
                MongoStoredKeyCheck.reportOwners(
                    fixture.primary, () -> fixture.session, output::add));
    assertTrue(failure.getMessage().contains("scheduler_event_outbox"));
    assertEquals(List.of(), output);
  }

  @Test
  void rejectsNonStringReferenceWithoutPrintingPartialCounts() {
    var fixture = new Fixture();
    DOCUMENTS.forEach(
        (collection, document) ->
            fixture.add(
                collection,
                collection.equals("scheduler_resource_permit") ? "{node_id: 123}" : document));
    var output = new ArrayList<String>();

    var failure =
        assertThrows(
            IllegalStateException.class,
            () ->
                MongoStoredKeyCheck.reportOwners(
                    fixture.primary, () -> fixture.session, output::add));
    assertTrue(failure.getMessage().contains("scheduler_resource_permit.node_id"));
    assertEquals(List.of(), output);
  }

  private static final class Fixture {
    final MongoDatabase primary = mock(MongoDatabase.class);
    final MongoDatabase local = mock(MongoDatabase.class, RETURNS_DEEP_STUBS);
    final MongoDatabase durable = mock(MongoDatabase.class, RETURNS_DEEP_STUBS);
    final ClientSession session = mock(ClientSession.class);

    Fixture() {
      when(primary.withReadPreference(ReadPreference.primary())).thenReturn(primary);
      when(primary.withReadConcern(ReadConcern.LOCAL)).thenReturn(local);
      when(primary.withReadConcern(ReadConcern.MAJORITY)).thenReturn(durable);
      when(primary.runCommand(new Document("hello", 1), ReadPreference.primary()))
          .thenReturn(new Document("isWritablePrimary", true));
      when(session.isCausallyConsistent()).thenReturn(true);
      when(session.getOperationTime()).thenReturn(new BsonTimestamp(1, 1));
      when(local.listCollectionNames(session).into(any()))
          .thenReturn(new HashSet<>(DOCUMENTS.keySet()));
      when(durable.listCollectionNames(session).into(any()))
          .thenReturn(new HashSet<>(DOCUMENTS.keySet()));
    }

    void add(String collection, String document) {
      var find = durable.getCollection(collection, BsonDocument.class).find(session);
      when(find.projection(any())).thenReturn(find);
      when(find.iterator())
          .thenAnswer(
              unused -> {
                var cursor = mock(MongoCursor.class);
                when(cursor.hasNext()).thenReturn(true, false);
                when(cursor.next()).thenReturn(BsonDocument.parse(document));
                return cursor;
              });
    }
  }
}
