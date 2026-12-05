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

import jakarta.persistence.Query;
import java.sql.Timestamp;
import run.ratchet.store.entity.PartitionSetEntity;

/** The first-generation set insert and its dialect's unique-key conflict handling. */
enum SqlPartitionSetInsert {
  MYSQL(
      """
                INSERT IGNORE INTO scheduler_partition_set (set_id, set_key, name, partition_count, latest_generation, latest_batch_id, sealed_generation, generation_started_at, owner_principal, version, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                """) {
    @Override
    boolean execute(QueryFactory queries, Query insert, String key) {
      if (insert.executeUpdate() != 0) return true;
      // The winner may have committed after this transaction's snapshot was taken.
      if (queries
          .prepare(
              "SELECT 1 FROM scheduler_partition_set WHERE set_key = ? LOCK IN SHARE MODE", key)
          .getResultList()
          .isEmpty()) {
        throw new IllegalStateException(
            "Partition set insert was ignored without an existing set key");
      }
      return false;
    }
  },
  POSTGRESQL(
      """
                INSERT INTO scheduler_partition_set (set_id, set_key, name, partition_count, latest_generation, latest_batch_id, sealed_generation, generation_started_at, owner_principal, version, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                ON CONFLICT (set_key) DO NOTHING
                """),
  ORACLE(
      """
                INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(scheduler_partition_set (set_key)) */ INTO scheduler_partition_set (set_id, set_key, name, partition_count, latest_generation, latest_batch_id, sealed_generation, generation_started_at, owner_principal, version, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                """),
  SQLSERVER(
      """
                INSERT INTO scheduler_partition_set (set_id, set_key, name, partition_count, latest_generation, latest_batch_id, sealed_generation, generation_started_at, owner_principal, version, created_at, updated_at)
                SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?
                WHERE NOT EXISTS (SELECT 1 FROM scheduler_partition_set WITH (UPDLOCK, HOLDLOCK)
                WHERE set_key = ?)
                """) {
    @Override
    boolean execute(QueryFactory queries, Query insert, String key) {
      return insert.setParameter(12, key).executeUpdate() != 0;
    }
  };

  @FunctionalInterface
  interface QueryFactory {
    Query prepare(String sql, Object... values);
  }

  private final String sql;

  SqlPartitionSetInsert(String sql) {
    this.sql = sql;
  }

  boolean insert(QueryFactory queries, SqlDialectCodec codec, PartitionSetEntity set) {
    Query query =
        queries.prepare(
            sql,
            codec.uuid(set.getSetId()),
            set.getSetKey(),
            set.getName(),
            set.getPartitionCount(),
            set.getLatestGeneration(),
            codec.uuid(set.getLatestBatchId()),
            set.getSealedGeneration(),
            Timestamp.from(set.getGenerationStartedAt()),
            set.getOwnerPrincipal(),
            Timestamp.from(set.getCreatedAt()),
            Timestamp.from(set.getUpdatedAt()));
    return execute(queries, query, set.getSetKey());
  }

  boolean execute(QueryFactory queries, Query insert, String key) {
    return insert.executeUpdate() != 0;
  }
}
