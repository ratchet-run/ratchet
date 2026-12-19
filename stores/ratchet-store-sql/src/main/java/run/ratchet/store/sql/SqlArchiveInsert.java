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

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.internal.NativeQueries;

/** Executes archive inserts in the caller's transaction. */
public final class SqlArchiveInsert {

  private SqlArchiveInsert() {}

  // With 33 parameters per row, 500 rows fit under 65,535. SQL Server allows 2,100, so use 63.
  @SuppressWarnings("SqlSourceToSinkFlow")
  public static void execute(
      EntityManager em,
      String rowPlaceholders,
      int rowsPerStatement,
      List<ArchivedJobEntity> rows,
      Function<UUID, Object> idEncoder) {
    for (int start = 0; start < rows.size(); start += rowsPerStatement) {
      var chunk = rows.subList(start, Math.min(start + rowsPerStatement, rows.size()));
      String sql =
          """
          INSERT INTO scheduler_job_archive (%s)
          VALUES %s
          """
              .formatted(
                  ArchiveParameterBinder.ARCHIVE_COLUMNS,
                  String.join(",", Collections.nCopies(chunk.size(), rowPlaceholders)));
      Query query = NativeQueries.create(em, sql);
      int parameter = 1;
      for (ArchivedJobEntity archive : chunk) {
        parameter = ArchiveParameterBinder.bind(query, archive, parameter, idEncoder);
      }
      query.executeUpdate();
    }
  }
}
