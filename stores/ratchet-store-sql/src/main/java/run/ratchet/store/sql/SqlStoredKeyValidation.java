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
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.SqlStoredKeyCheck;
import run.ratchet.store.migration.SqlStoredKeyCheck.Dialect;

/** Validates scheduler keys when the runtime calls the SQL store's validation hook. */
public final class SqlStoredKeyValidation {
  private SqlStoredKeyValidation() {}

  public static void validate(EntityManager em, SqlDialectCodec codec) {
    Dialect dialect =
        switch (codec) {
          case MYSQL -> Dialect.MYSQL;
          case POSTGRESQL -> Dialect.POSTGRESQL;
          case SQLSERVER -> Dialect.SQLSERVER;
          case ORACLE -> {
            requireOracleUtf8(em);
            yield Dialect.ORACLE;
          }
        };
    SqlStoredKeyCheck.validateOnce(em, dialect);
  }

  private static void requireOracleUtf8(EntityManager em) {
    String charset =
        (String)
            NativeQueries.create(
                    em,
                    "SELECT value FROM nls_database_parameters WHERE parameter ="
                        + " 'NLS_CHARACTERSET'")
                .getSingleResult();
    if (!"AL32UTF8".equals(charset)) {
      throw new SchemaMigrationException(
          "Ratchet scheduler keys require AL32UTF8. Current database character set: " + charset);
    }
  }
}
