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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.store.entity.JobExecutionType;

class MysqlJobRowMapperTest {

  private static final UUID JOB_ID = UUID.fromString("019ae3d1-3f82-7e18-9f09-a9f000000403");

  @Test
  void hydrateWrapsInvalidEnumWithColumnContext() {
    Object[] row = liveRow();
    row[1] = "UNKNOWN_TYPE";

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class, () -> new MysqlJobRowMapper().hydrateJobEntity(row));

    assertTrue(thrown.getMessage().contains(JOB_ID.toString()));
    assertTrue(thrown.getMessage().contains("job_type"));
    assertTrue(thrown.getMessage().contains("UNKNOWN_TYPE"));
    assertInstanceOf(IllegalArgumentException.class, thrown.getCause());
  }

  @Test
  void hydrateRejectsRowsWithNoEffectiveStatus() {
    Object[] row = liveRow();
    row[MysqlJobRowMapper.IDX_Q_STATUS] = null;

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class, () -> new MysqlJobRowMapper().hydrateJobEntity(row));

    assertTrue(thrown.getMessage().contains("no live or terminal status"));
  }

  @Test
  void hydratesTheStoredClaimOwnerWithoutStrippingIt() {
    Object[] row = liveRow();
    String storedOwner = "legacy-owner ";
    row[MysqlJobRowMapper.IDX_Q_STATUS] = "RUNNING";
    row[MysqlJobRowMapper.IDX_Q_STATUS + 3] = storedOwner;
    var job = new MysqlJobRowMapper().hydrateJobEntity(row);
    assertEquals(storedOwner, job.getPickedBy());
    job.setPickedBy(" replacement ");
    assertEquals(" replacement ", job.getPickedBy());
  }

  @Test
  void hydratesJobRowVersion() {
    Object[] row = liveRow();
    row[54] = 12;
    assertEquals(12, new MysqlJobRowMapper().hydrateJobEntity(row).getRowVersion());
  }

  @Test
  void hydratesStoredSignalAndTargetWithoutStripping() {
    Object[] row = liveRow();
    row[MysqlJobRowMapper.IDX_Q_STATUS] = "WAITING";
    row[43] = "approval ";
    row[55] = "platform ";

    var job = new MysqlJobRowMapper().hydrateJobEntity(row);
    assertEquals("approval ", job.getSignalKey());
    assertEquals("platform ", job.getExecutionTarget());

    job.setSignalKey("replacement ");
    job.setExecutionTarget("platform ");
    assertEquals("replacement ", job.getSignalKey());
    assertEquals("platform", job.getExecutionTarget());
  }

  private static Object[] liveRow() {
    Object[] row = new Object[MysqlJobRowMapper.HYDRATION_COL_COUNT];
    row[53] = 0L;
    row[54] = 0;
    Instant now = Instant.parse("2026-05-12T14:30:00Z");
    row[0] = JOB_ID.toString();
    row[1] = JobExecutionType.SINGLE.name();
    row[2] = JobPriority.NORMAL.persistedCode();
    row[3] = 3;
    row[4] = BackoffPolicy.NONE.name();
    row[5] = 0;
    row[6] = 60;
    row[11] = "example.Job"; // target_class
    row[12] = "run"; // method_name
    row[20] = now; // created_at
    row[MysqlJobRowMapper.IDX_Q_STATUS] = "PENDING";
    row[MysqlJobRowMapper.IDX_Q_STATUS + 1] = now; // q.scheduled_time
    row[MysqlJobRowMapper.IDX_Q_STATUS + 2] = 0; // q.attempts
    row[MysqlJobRowMapper.IDX_Q_STATUS + 7] = 0; // q.version
    row[MysqlJobRowMapper.IDX_Q_STATUS + 8] = now; // q.updated_at
    return row;
  }
}
