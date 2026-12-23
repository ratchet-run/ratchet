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
import static run.ratchet.tck.store.StatementHintAudit.Kind.HINTED;
import static run.ratchet.tck.store.StatementHintAudit.Kind.IGNORED;
import static run.ratchet.tck.store.StatementHintAudit.Kind.PLAIN_READ;
import static run.ratchet.tck.store.StatementHintAudit.Kind.UNHINTED_WRITE;

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.tck.store.StatementHintAudit;

class StatementHintAuditTest {
  @Test
  void recognizesHintAfterComments() {
    assertEquals(
        HINTED, StatementHintAudit.classify(MysqlSnapshotIsolation.HINT + "UPDATE t SET x=1"));
    assertEquals(
        HINTED,
        StatementHintAudit.classify(
            """
            /* Hibernate */ /* query */
            /*m!110602 set   statement INNODB_SNAPSHOT_ISOLATION = off for */
            SELECT * FROM scheduler_job FOR UPDATE
            """));
  }

  @Test
  void countsOnlyTheWriteTarget() {
    String sql = "insert ignore into scheduler_job_tag select * from scheduler_job";
    assertEquals(
        Optional.of("scheduler_job_tag"),
        StatementHintAudit.hintedWriteTable(MysqlSnapshotIsolation.HINT + sql));
    assertEquals(Optional.empty(), StatementHintAudit.hintedWriteTable(sql));
    assertEquals(
        Optional.empty(),
        StatementHintAudit.hintedWriteTable(
            MysqlSnapshotIsolation.HINT + "SELECT * FROM scheduler_job FOR UPDATE"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "/* Hibernate */ select j.id from scheduler_job j",
        "(select * from scheduler_job)",
        "WITH x AS (SELECT 1) SELECT * FROM x",
        "select count(*) from scheduler_job",
        "select 'for update' from scheduler_job"
      })
  void reads(String sql) {
    assertEquals(PLAIN_READ, StatementHintAudit.classify(sql));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "select * from t for update",
        "select * from t for share nowait",
        "SELECT * FROM t LOCK IN SHARE MODE",
        "(SELECT * FROM t FOR UPDATE SKIP LOCKED)",
        "update scheduler_job set status=1",
        "UPDATE t JOIN u ON t.id=u.id SET t.x=u.x",
        "INSERT INTO t SELECT * FROM u",
        "INSERT IGNORE INTO t VALUES (1)",
        "REPLACE INTO t VALUES (1)",
        "WITH x AS (SELECT 1) UPDATE t SET x=1",
        "WITH x AS (SELECT 1), y AS (SELECT * FROM x) DELETE FROM t",
        "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
        "DELETE p FROM t p JOIN u ON p.id=u.id",
        "CALL proc()",
        "DO 1",
        "/*M! SET STATEMENT innodb_snapshot_isolation=ON FOR */ UPDATE t SET x=1"
      })
  void writes(String sql) {
    assertEquals(UNHINTED_WRITE, StatementHintAudit.classify(sql));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "SET autocommit=0", "COMMIT", "ROLLBACK", "START TRANSACTION", "BEGIN",
        "SAVEPOINT s", "RELEASE SAVEPOINT s", "XA END 'id'", "SHOW VARIABLES", "USE db",
        "SELECT @@session.transaction_isolation", "SELECT @@autocommit, DATABASE()"
      })
  void housekeeping(String sql) {
    assertEquals(IGNORED, StatementHintAudit.classify(sql));
  }
}
