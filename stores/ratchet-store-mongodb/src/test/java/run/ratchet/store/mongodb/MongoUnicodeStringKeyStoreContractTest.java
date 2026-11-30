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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.ReadPreference;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.bson.BsonDocument;
import org.bson.BsonString;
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
        () -> MongoStoredKeyCheck.validate(fixture.database()));
  }

  @Test
  void bothChecksReadFromThePrimaryWithASecondaryConfigured() {
    var db = fixture.database();
    db.getCollection("scheduler_store_migration")
        .deleteOne(Filters.eq("_id", "strip-stored-keys-v1"));
    var secondary = db.withReadPreference(ReadPreference.secondary());
    record Find(String collection, String mode, String concern) {}
    var reads = new ArrayList<Find>();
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
                    cmd.getDocument("readConcern").getString("level").getValue()));
          }
          if ("hello".equals(event.getCommandName())) primaryChecks.incrementAndGet();
        },
        () -> {
          MongoStoredKeyCheck.validate(secondary);
          MongoStoredKeyCheck.validateOnce(secondary);
          return null;
        });
    assertTrue(primaryChecks.get() >= 4);
    assertTrue(
        reads.stream().anyMatch(find -> find.collection().equals("scheduler_store_migration")));
    assertTrue(
        reads.stream().filter(find -> find.collection().equals("scheduler_lock")).count() >= 2);
    for (var find : reads) {
      assertTrue(
          find.mode().equals("primary") || find.mode().equals("primaryPreferred"), find.mode());
      assertEquals("local", find.concern());
    }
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
