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
package run.ratchet.testsuite.startup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import org.jboss.arquillian.container.test.api.Deployer;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;
import run.ratchet.store.util.EncryptionEnvelope;
import run.ratchet.testsuite.tck.RecordingKeyProvider;
import run.ratchet.testsuite.tck.RecordingPayloadEncryption;

@ExtendWith(ArquillianExtension.class)
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class EarlySubmitStartupIT {
  private static final String NAME = "startup-early";
  private static final StartupDeployment APP = new StartupDeployment(NAME);

  @ArquillianResource private Deployer deployer;

  @Deployment(name = NAME, managed = false, testable = false)
  public static WebArchive war() {
    return APP.war(
        EarlySubmission.class, RecordingKeyProvider.class, RecordingPayloadEncryption.class);
  }

  @Test
  void observerSubmitsWithGlobalEncryption() throws Exception {
    StartupChecks.withStartedDeployment(
        deployer,
        APP,
        db -> {
          StartupChecks.awaitSubmitted(db, APP);
          assertStoredPayload(db);
        });
  }

  private static void assertStoredPayload(Connection db) throws SQLException {
    String sql =
        """
        SELECT encrypted_payload, encryption_key_id, payload
        FROM scheduler_job WHERE business_key = ?
        """;
    try (var query = db.prepareStatement(sql)) {
      query.setString(1, APP.nodeId());
      try (var rows = query.executeQuery()) {
        assertTrue(rows.next());
        assertTrue(rows.getBoolean(1));
        assertEquals("tck-it-key-1", rows.getString(2));
        String payload = rows.getString(3);
        assertTrue(payload.contains(EncryptionEnvelope.MARKER));
        assertFalse(payload.contains(EarlySubmission.ARGUMENT));
        assertFalse(rows.next(), "The observer must submit once");
      }
    }
  }
}
