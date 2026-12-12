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
package run.ratchet.store.migration;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import run.ratchet.api.Incubating;
import run.ratchet.store.migration.internal.LegacyTagNormalization;

/** The 0.6.0 data migration for tags shared by executable jobs and recurring masters. */
@Incubating
public final class JobTagMigration {
  static final String DIRECTIVE = "-- ratchet:normalize-job-tags-v1";
  static final String STRIP_DIRECTIVE = "-- ratchet:normalize-job-tags-v2";
  static final String STRIP_CHECK = "normalize-job-tags-v2";
  private static final int OWNERS_PER_PAGE = 256;

  private JobTagMigration() {}

  /**
   * Normalizes existing tag rows using the 0.6.0 migration rule and merges duplicates. External
   * migration tools can call this method in a Java migration after applying the preceding vendor
   * scripts. Stop all Ratchet writers first. The caller owns the transaction, commit and rollback.
   *
   * @param connection migration connection with auto-commit disabled
   * @throws SQLException if the migration cannot be completed
   */
  public static void migrate(Connection connection) throws SQLException {
    requireTransaction(connection);
    rewrite(connection, LegacyTagNormalization::normalize);
  }

  /**
   * Applies the 0.7.0 tag rule after validating all live memberships. Stop all Ratchet writers and
   * reconcile worker configuration before calling it. The caller owns the transaction.
   *
   * @param connection migration connection with auto-commit disabled
   * @throws SQLException if the migration cannot be completed
   */
  public static void migrateV2(Connection connection) throws SQLException {
    requireTransaction(connection);
    TagMigrationCheck.requireSafe(
        (receiver, malformed) -> SqlStoredKeyCheck.scanTagOwners(connection, receiver));
    rewrite(connection, TagMigrationCheck::normalize);
    try (var existing =
        connection.prepareStatement(
            "SELECT completed FROM ratchet_upgrade_check WHERE check_name = ?")) {
      existing.setString(1, STRIP_CHECK);
      try (var rows = existing.executeQuery()) {
        if (rows.next() && rows.getInt(1) == 1) return;
      }
    }
    try (var insert =
        connection.prepareStatement(
            "INSERT INTO ratchet_upgrade_check (check_name, completed) VALUES (?, 1)")) {
      insert.setString(1, STRIP_CHECK);
      insert.executeUpdate();
    }
  }

  private static void requireTransaction(Connection connection) throws SQLException {
    if (connection.getAutoCommit()) {
      throw new SQLException("Job tag migration requires an explicit transaction");
    }
  }

  private static void rewrite(Connection connection, Function<List<String>, List<String>> normalize)
      throws SQLException {
    try (var verify =
            connection.prepareStatement("SELECT tag FROM scheduler_job_tag WHERE job_id = ?");
        var delete = connection.prepareStatement("DELETE FROM scheduler_job_tag WHERE job_id = ?");
        var insert =
            connection.prepareStatement(
                "INSERT INTO scheduler_job_tag (job_id, tag) VALUES (?, ?)")) {
      Object after = null;
      Object end;
      while ((end = lastOwnerInPage(connection, after)) != null) {
        for (OwnerTags owner : readPage(connection, after, end)) {
          List<String> normalized = normalize.apply(owner.tags());
          if (!owner.tags().equals(normalized)) {
            delete.setObject(1, owner.id());
            delete.executeUpdate();
            insert.setObject(1, owner.id());
            for (String tag : normalized) {
              insert.setString(2, tag);
              insert.addBatch();
            }
            try {
              insert.executeBatch();
              // Some database configurations truncate oversized strings instead of rejecting the
              // write. Check what persisted before we allow the migration transaction to commit.
              verify.setObject(1, owner.id());
              Set<String> persisted = new HashSet<>();
              try (var rows = verify.executeQuery()) {
                while (rows.next()) persisted.add(rows.getString(1));
              }
              if (!persisted.equals(Set.copyOf(normalized))) {
                throw new SQLException("Normalized tags did not round-trip exactly");
              }
            } catch (SQLException failure) {
              String id =
                  owner.id() instanceof byte[] bytes
                      ? HexFormat.of().formatHex(bytes)
                      : owner.id().toString();
              throw new SQLException(
                  "Cannot persist normalized tags for scheduler_job_tag.job_id "
                      + id
                      + ". Roll back, reconcile this owner's tags and its worker filters to"
                      + " representable spellings, then retry.",
                  failure);
            }
          }
        }
        after = end;
      }
    }
  }

  // Page by owner. All variants of a tag belonging to the same job must be compared together.
  // Keep identifiers in the driver's native UUID or binary form for indexed range predicates.
  static Object lastOwnerInPage(Connection connection, Object after) throws SQLException {
    String condition = after == null ? "" : " WHERE job_id > ?";
    try (var statement =
        connection.prepareStatement(
            "SELECT DISTINCT job_id FROM scheduler_job_tag" + condition + " ORDER BY job_id")) {
      if (after != null) statement.setObject(1, after);
      statement.setMaxRows(OWNERS_PER_PAGE);
      try (var rows = statement.executeQuery()) {
        Object end = null;
        while (rows.next()) end = rows.getObject(1);
        return end;
      }
    }
  }

  private static List<OwnerTags> readPage(Connection connection, Object after, Object end)
      throws SQLException {
    String condition = after == null ? "job_id <= ?" : "job_id <= ? AND job_id > ?";
    try (PreparedStatement statement =
        connection.prepareStatement(
            "SELECT job_id, tag FROM scheduler_job_tag WHERE "
                + condition
                + " ORDER BY job_id, tag")) {
      statement.setObject(1, end);
      if (after != null) statement.setObject(2, after);
      try (var rows = statement.executeQuery()) {
        List<OwnerTags> page = new ArrayList<>();
        OwnerTags current = null;
        while (rows.next()) {
          Object id = rows.getObject(1);
          if (current == null || !Objects.deepEquals(id, current.id())) {
            current = new OwnerTags(id, new ArrayList<>());
            page.add(current);
          }
          current.tags().add(rows.getString(2));
        }
        return page;
      }
    }
  }

  private record OwnerTags(Object id, List<String> tags) {}
}
