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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static run.ratchet.store.mongodb.MongoFieldNames.ACTIVE_COUNT;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.NODE_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.PICKED_BY;
import static run.ratchet.store.mongodb.MongoFieldNames.RESOURCE_NAME;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;

import com.mongodb.MongoClientSettings;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.TransactionBody;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.WriteModel;
import com.mongodb.client.result.DeleteResult;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobLogEntity;

class MongoAuxiliaryOperationsTest {

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @SuppressWarnings("unchecked")
  void logAppendRechecksOwnerEncryptionBeforeInsert(boolean flagChanged) {
    var ctx = mock(MongoStoreContext.class);
    var session = mock(ClientSession.class);
    MongoCollection<Document> jobs = mock(MongoCollection.class);
    MongoCollection<Document> logs = mock(MongoCollection.class);
    FindIterable<Document> owners = mock(FindIterable.class);
    MongoCursor<Document> cursor = mock(MongoCursor.class);
    var id = UUID.randomUUID();
    var live = new JobLogEntity(id, Instant.now(), JobLogEntity.LogLevel.INFO, "live");
    when(ctx.startSession())
        .thenAnswer(
            invocation -> {
              assertNotNull(live.getId());
              return session;
            });
    when(ctx.jobs()).thenReturn(jobs);
    when(ctx.jobLogs()).thenReturn(logs);
    when(session.withTransaction(any(TransactionBody.class), any(TransactionOptions.class)))
        .thenAnswer(invocation -> ((TransactionBody<?>) invocation.getArgument(0)).execute());
    when(jobs.find(any(Bson.class))).thenReturn(owners);
    when(jobs.find(eq(session), any(Bson.class))).thenReturn(owners);
    when(owners.projection(any(Bson.class))).thenReturn(owners);
    when(owners.iterator()).thenReturn(cursor);
    when(cursor.hasNext()).thenReturn(true, false, true, false);
    when(cursor.next())
        .thenReturn(
            new Document(ID, id), new Document(ID, id).append("encrypted_payload", flagChanged));
    var missing =
        new JobLogEntity(UUID.randomUUID(), Instant.now(), JobLogEntity.LogLevel.INFO, "gone");
    var append = new MongoAuxiliaryOperations(ctx);
    if (flagChanged) {
      assertThrows(
          RatchetTransientStoreException.class, () -> append.appendLogs(List.of(missing, live)));
      verify(logs, never()).insertMany(eq(session), anyList());
      return;
    }
    assertEquals(1, append.appendLogs(List.of(missing, live)));
    verify(logs, never()).find(any(Bson.class));
    var order = inOrder(jobs, logs, ctx);
    order.verify(jobs).find(any(Bson.class));
    order.verify(ctx).startSession();
    order.verify(jobs).updateMany(eq(session), any(Bson.class), any(Bson.class));
    order.verify(jobs).find(eq(session), any(Bson.class));
    order.verify(logs).insertMany(session, List.of(DocumentMapper.toDocument(live)));
  }

  @Test
  @SuppressWarnings("unchecked")
  void logAppendDoesNotCountStoredLinesOfAJobDeletedMeanwhile() {
    var ctx = mock(MongoStoreContext.class);
    var session = mock(ClientSession.class);
    MongoCollection<Document> jobs = mock(MongoCollection.class);
    MongoCollection<Document> logs = mock(MongoCollection.class);
    FindIterable<Document> owners = mock(FindIterable.class);
    FindIterable<Document> stored = mock(FindIterable.class);
    MongoCursor<Document> ownerRows = mock(MongoCursor.class);
    MongoCursor<Document> storedRows = mock(MongoCursor.class);
    var deleted = UUID.randomUUID();
    var kept = UUID.randomUUID();
    var replayed = new JobLogEntity(deleted, Instant.now(), JobLogEntity.LogLevel.INFO, "stored");
    replayed.setId(UUID.randomUUID());
    var late = new JobLogEntity(deleted, Instant.now(), JobLogEntity.LogLevel.INFO, "late");
    var live = new JobLogEntity(kept, Instant.now(), JobLogEntity.LogLevel.INFO, "live");
    when(ctx.startSession()).thenReturn(session);
    when(ctx.jobs()).thenReturn(jobs);
    when(ctx.jobLogs()).thenReturn(logs);
    when(session.withTransaction(any(TransactionBody.class), any(TransactionOptions.class)))
        .thenAnswer(invocation -> ((TransactionBody<?>) invocation.getArgument(0)).execute());
    when(jobs.find(any(Bson.class))).thenReturn(owners);
    when(jobs.find(eq(session), any(Bson.class))).thenReturn(owners);
    when(owners.projection(any(Bson.class))).thenReturn(owners);
    when(owners.iterator()).thenReturn(ownerRows);
    // Both jobs exist at first. The transaction finds only the second one.
    when(ownerRows.hasNext()).thenReturn(true, true, false, true, false);
    when(ownerRows.next())
        .thenReturn(new Document(ID, deleted), new Document(ID, kept), new Document(ID, kept));
    when(logs.find(any(Bson.class))).thenReturn(stored);
    when(stored.projection(any(Bson.class))).thenReturn(stored);
    when(stored.iterator()).thenReturn(storedRows);
    when(storedRows.hasNext()).thenReturn(true, false);
    when(storedRows.next()).thenReturn(new Document(ID, replayed.getId()).append(JOB_ID, deleted));

    assertEquals(1, new MongoAuxiliaryOperations(ctx).appendLogs(List.of(replayed, late, live)));

    verify(logs).insertMany(session, List.of(DocumentMapper.toDocument(live)));
  }

  @Test
  @SuppressWarnings("unchecked")
  void cleanupDeletesOnlyEndedClaimsAndDecrementsOnlyTheirCounts() {
    for (boolean missing : List.of(false, true)) {
      var ctx = mock(MongoStoreContext.class);
      var session = mock(ClientSession.class);
      MongoCollection<Document> permits = mock(MongoCollection.class);
      MongoCollection<Document> jobs = mock(MongoCollection.class);
      MongoCollection<Document> nodes = mock(MongoCollection.class);
      MongoCollection<Document> limits = mock(MongoCollection.class);
      when(ctx.startSession()).thenReturn(session);
      when(ctx.resourcePermits()).thenReturn(permits);
      when(ctx.jobs()).thenReturn(jobs);
      when(ctx.resourceLimits()).thenReturn(limits);
      if (missing) when(ctx.nodes()).thenReturn(nodes);
      when(session.withTransaction(any(TransactionBody.class), any(TransactionOptions.class)))
          .thenAnswer(invocation -> ((TransactionBody<?>) invocation.getArgument(0)).execute());
      List<Document> candidates =
          List.of(
              permit("kept", "live-job", "res-kept"),
              permit("moved", "moved-job", "res-removed"),
              permit("gone", "gone-job", "res-removed"));
      FindIterable<Document> candidateRows = iterable(candidates);
      when(permits.find(eq(session), any(Bson.class))).thenReturn(candidateRows);
      when(jobs.find(eq(session), any(Bson.class)))
          .thenAnswer(
              invocation -> {
                Document filter = bson(invocation.getArgument(1));
                assertTrue(filter.toJson().contains("RUNNING"));
                assertTrue(filter.toJson().contains("live-job"));
                return iterable(
                    List.of(
                        new Document(ID, "live-job")
                            .append(STATUS, "RUNNING")
                            .append(PICKED_BY, "stale"),
                        new Document(ID, "moved-job")
                            .append(STATUS, "RUNNING")
                            .append(PICKED_BY, "new")));
              });
      if (missing) {
        FindIterable<Document> noNodes = iterable(List.of());
        when(nodes.find(eq(session), any(Bson.class))).thenReturn(noNodes);
      }
      when(permits.deleteMany(eq(session), any(Bson.class)))
          .thenReturn(DeleteResult.acknowledged(2));
      var operations = new MongoAuxiliaryOperations(ctx);
      assertEquals(
          2,
          missing
              ? operations.cleanupPermitsOfMissingNodes(Instant.now())
              : operations.cleanupOrphanedPermits(List.of("stale")));
      ArgumentCaptor<Bson> deleted = ArgumentCaptor.forClass(Bson.class);
      verify(permits).deleteMany(eq(session), deleted.capture());
      assertEquals(
          new Document(ID, new Document("$in", List.of("moved", "gone"))),
          bson(deleted.getValue()));
      ArgumentCaptor<List<WriteModel<Document>>> writes = ArgumentCaptor.forClass(List.class);
      verify(limits).bulkWrite(eq(session), writes.capture(), any(BulkWriteOptions.class));
      assertEquals(1, writes.getValue().size());
      var update = (UpdateOneModel<Document>) writes.getValue().get(0);
      assertEquals(new Document(ID, "res-removed"), bson(update.getFilter()));
      assertEquals(new Document("$inc", new Document(ACTIVE_COUNT, -2)), bson(update.getUpdate()));
    }
  }

  private static Document permit(String id, String job, String resource) {
    return new Document(ID, id)
        .append(JOB_ID, job)
        .append(NODE_ID, "stale")
        .append(RESOURCE_NAME, resource);
  }

  @SuppressWarnings("unchecked")
  private static FindIterable<Document> iterable(List<Document> documents) {
    FindIterable<Document> iterable = mock(FindIterable.class);
    doAnswer(
            invocation -> {
              ArrayList<Document> result = invocation.getArgument(0);
              result.addAll(documents);
              return result;
            })
        .when(iterable)
        .into(any(ArrayList.class));
    doAnswer(
            invocation -> {
              Consumer<Document> consumer = invocation.getArgument(0);
              documents.forEach(consumer);
              return null;
            })
        .when(iterable)
        .forEach(any(Consumer.class));
    return iterable;
  }

  private static Document bson(Bson value) {
    return Document.parse(
        value
            .toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry())
            .toJson());
  }
}
