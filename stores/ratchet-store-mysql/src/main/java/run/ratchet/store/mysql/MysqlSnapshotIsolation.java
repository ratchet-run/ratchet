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

import java.sql.SQLException;

/**
 * MariaDB 11.6.2 and later turn innodb_snapshot_isolation on by default. Ratchet's statements run
 * with it off, as on MySQL and older MariaDB, where row locks and compare-and-set updates already
 * keep them correct. MySQL ignores the executable comment.
 */
final class MysqlSnapshotIsolation {
  static final String HINT = "/*M! SET STATEMENT innodb_snapshot_isolation=OFF FOR */ ";
  static final String VARIABLE = "innodb_snapshot_isolation";

  private MysqlSnapshotIsolation() {}

  static boolean isUnknownVariable(Throwable t) {
    for (Throwable cause = t; cause != null; cause = cause.getCause()) {
      if (cause instanceof SQLException sql
          && sql.getErrorCode() == 1193
          && sql.getMessage() != null
          && sql.getMessage().contains(VARIABLE)) {
        return true;
      }
    }
    return false;
  }
}
