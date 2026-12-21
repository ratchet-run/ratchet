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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.util.EncryptionEnvelope;
import run.ratchet.store.util.StoredDataFailure;

class SqlStoredJobReadTest {

  private static final UUID JOB_ID = UUID.fromString("019ae3d1-3f82-7e18-9f09-a9f000000031");
  private static final String NEWER_FRAME =
      EncryptionEnvelope.MARKER
          + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {2, 0, 0, 0, 0});
  private static final AbstractJobRowMapper MAPPER = new AbstractJobRowMapper("Test") {};

  @Test
  void newerEnvelopeAfterAnUnknownValueWaitsForAnUpgradedNode() {
    String newerArgs =
        """
        {"target":"example.Job","method":"run","methodDescriptor":"()V","isStatic":true,"args":"%s"}
        """
            .formatted(NEWER_FRAME);
    for (int column :
        List.of(
            AbstractJobRowMapper.IDX_PAYLOAD,
            AbstractJobRowMapper.IDX_ON_SUCCESS,
            AbstractJobRowMapper.IDX_ON_FAILURE,
            AbstractJobRowMapper.IDX_PARAMS)) {
      Object[] row = liveRow();
      row[AbstractJobRowMapper.IDX_BACKOFF_POLICY] = "FUTURE";
      row[column] =
          column == AbstractJobRowMapper.IDX_PARAMS
              ? "{\"tenant\":\"" + NEWER_FRAME + "\"}"
              : newerArgs;
      assertEquals(StoredDataFailure.NEWER_ENVELOPE, failureOf(row), "column " + column);
    }
    Object[] row = liveRow();
    row[AbstractJobRowMapper.IDX_BACKOFF_POLICY] = "FUTURE";
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(row));
  }

  private static StoredDataFailure failureOf(Object[] row) {
    var stored =
        assertInstanceOf(
            StoredJob.Undecodable.class,
            SqlJobReadOperations.readStoredJob(row, MAPPER::hydrateRow).storedJob());
    assertEquals(JOB_ID, stored.metadata().getId());
    return StoredDataFailure.classify(stored.cause());
  }

  private static Object[] liveRow() {
    Object[] row = new Object[AbstractJobRowMapper.HYDRATION_COL_COUNT];
    Instant now = Instant.parse("2026-05-12T14:30:00Z");
    row[AbstractJobRowMapper.IDX_JOB_ID] = JOB_ID;
    row[AbstractJobRowMapper.IDX_JOB_TYPE] = JobExecutionType.SINGLE.name();
    row[AbstractJobRowMapper.IDX_PRIORITY] = JobPriority.NORMAL.persistedCode();
    row[AbstractJobRowMapper.IDX_MAX_RETRIES] = 3;
    row[AbstractJobRowMapper.IDX_BACKOFF_POLICY] = BackoffPolicy.NONE.name();
    row[AbstractJobRowMapper.IDX_BACKOFF_PARAM_MS] = 0;
    row[AbstractJobRowMapper.IDX_TIMEOUT_SEC] = 60;
    row[AbstractJobRowMapper.IDX_TARGET_CLASS] = "example.Job";
    row[AbstractJobRowMapper.IDX_METHOD_NAME] = "run";
    row[AbstractJobRowMapper.IDX_CREATED_AT] = now;
    row[AbstractJobRowMapper.IDX_Q_STATUS] = "PENDING";
    row[AbstractJobRowMapper.IDX_Q_SCHEDULED_TIME] = now;
    row[AbstractJobRowMapper.IDX_Q_ATTEMPTS] = 0;
    row[AbstractJobRowMapper.IDX_Q_VERSION] = 0;
    row[AbstractJobRowMapper.IDX_Q_UPDATED_AT] = now;
    row[AbstractJobRowMapper.IDX_Q_CLAIM_SEQ] = 0L;
    row[AbstractJobRowMapper.IDX_ROW_VERSION] = 0;
    return row;
  }
}
