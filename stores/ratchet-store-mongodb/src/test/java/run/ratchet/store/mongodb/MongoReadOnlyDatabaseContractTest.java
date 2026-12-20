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

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import run.ratchet.tck.store.AbstractReadOnlyDatabaseContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class MongoReadOnlyDatabaseContractTest extends AbstractReadOnlyDatabaseContract {

  private static final int USER_WRITES_BLOCKED = 371;

  private static final MongoTestFixture fixture = new MongoTestFixture();

  @AfterAll
  static void closeFixture() {
    fixture.close();
  }

  @Override
  protected JobStoreContractFixture fixture() {
    return fixture;
  }

  @Override
  protected void setReadOnly(boolean readOnly) {
    fixture
        .adminDatabase()
        .runCommand(new Document("setUserWriteBlockMode", 1).append("global", readOnly));
  }

  @Override
  protected boolean isRefusedWrite(Throwable cause) {
    if (cause instanceof MongoBulkWriteException bulk) {
      return bulk.getWriteErrors().stream()
          .anyMatch(error -> error.getCode() == USER_WRITES_BLOCKED);
    }
    return cause instanceof MongoException mongo && mongo.getCode() == USER_WRITES_BLOCKED;
  }
}
