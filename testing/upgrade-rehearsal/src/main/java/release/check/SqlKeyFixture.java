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
package release.check;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrator;

public class SqlKeyFixture extends KeyFixture {
  public static void main(String[] args) throws Exception {
    String phase = args[0];
    String store = args[1];
    UUID master = master();
    // SQL Server 0.5.0 VARCHAR commonly uses a code page that loses U+3000/U+2028.
    String padded = store.equals("sqlserver") ? " " + CLEAN : PADDED;
    var before = java.util.Map.of(CLEAN, BEFORE.get(CLEAN), padded, BEFORE.get(PADDED));
    var ds =
        new DriverManagerDataSource(
            System.getenv("SPRING_DATASOURCE_URL"),
            System.getenv("SPRING_DATASOURCE_USERNAME"),
            System.getenv("SPRING_DATASOURCE_PASSWORD"));
    if (phase.equals("key-migrate")) {
      String name = Character.toUpperCase(store.charAt(0)) + store.substring(1);
      var dialect =
          Class.forName("run.ratchet.store." + store + "." + name + "SchemaMigrationDialect")
              .asSubclass(SchemaMigrationDialect.class)
              .getConstructor()
              .newInstance();
      new SchemaMigrator(ds, dialect).migrate();
    }
    try (var c = ds.getConnection()) {
      c.setAutoCommit(false);
      try {
        switch (phase) {
          case "key-seed" -> {
            verifyLocks(c, padded, java.util.Map.of());
            check(tags(c, store, master).isEmpty(), "fixture master already has GPU tags");
            for (var lock : before.entrySet()) {
              try (var insert =
                  c.prepareStatement(
                      "INSERT INTO scheduler_lock (lock_name,owner_node,locked_at,expires_at) VALUES (?,?,CURRENT_TIMESTAMP,?)")) {
                insert.setString(1, lock.getKey());
                insert.setString(2, lock.getValue());
                insert.setTimestamp(
                    3,
                    java.sql.Timestamp.from(
                        java.time.Instant.now().plus(java.time.Duration.ofDays(30))));
                check(insert.executeUpdate() == 1, "lock insert");
              }
            }
            for (String tag : RAW_TAGS) {
              try (var insert =
                  c.prepareStatement("INSERT INTO scheduler_job_tag (job_id,tag) VALUES (?,?)")) {
                bindId(insert, store, master);
                insert.setString(2, tag);
                check(insert.executeUpdate() == 1, "tag insert");
              }
            }
            verifyLocks(c, padded, before);
            check(tags(c, store, master).equals(RAW_TAGS), "distinct raw recurring tags");
          }
          case "key-repair" -> {
            verifyLocks(c, padded, before);
            try (var repair =
                c.prepareStatement(
                    "UPDATE scheduler_lock SET lock_name=? WHERE lock_name=? AND owner_node=?")) {
              repair.setString(1, RENAMED);
              repair.setString(2, padded);
              repair.setString(3, before.get(padded));
              check(repair.executeUpdate() == 1, "rename exactly one fixture lock");
            }
            verifyLocks(c, padded, AFTER);
            check(tags(c, store, master).equals(RAW_TAGS), "tags unchanged during lock repair");
          }
          case "key-migrate" -> {
            verifyLocks(c, padded, AFTER);
            check(
                tags(c, store, master).equals(Set.of("gpu")),
                "one canonical recurring tag before registration");
          }
          default -> throw new IllegalArgumentException(phase);
        }
        c.commit();
      } catch (Exception e) {
        c.rollback();
        throw e;
      }
    }
    System.out.println("Verified " + phase + " for " + store);
  }

  static void bindId(PreparedStatement stmt, String store, UUID id) throws Exception {
    if (store.equals("postgresql")) stmt.setObject(1, id);
    else
      stmt.setBytes(
          1,
          ByteBuffer.allocate(16)
              .putLong(id.getMostSignificantBits())
              .putLong(id.getLeastSignificantBits())
              .array());
  }

  static Set<String> tags(Connection c, String store, UUID id) throws Exception {
    var tags = new HashSet<String>();
    try (var stmt = c.prepareStatement("SELECT tag FROM scheduler_job_tag WHERE job_id=?")) {
      bindId(stmt, store, id);
      try (var rows = stmt.executeQuery()) {
        while (rows.next()) check(tags.add(rows.getString(1)), "duplicate recurring tag");
      }
    }
    return Set.copyOf(gpuTags(tags));
  }

  static void verifyLocks(Connection c, String padded, java.util.Map<String, String> expected)
      throws Exception {
    var locks = new HashMap<String, String>();
    try (var stmt =
        c.prepareStatement(
            "SELECT lock_name, owner_node FROM scheduler_lock WHERE lock_name IN (?,?,?)")) {
      stmt.setString(1, CLEAN);
      stmt.setString(2, padded);
      stmt.setString(3, RENAMED);
      try (var rows = stmt.executeQuery()) {
        while (rows.next()) locks.put(rows.getString(1), rows.getString(2));
      }
    }
    check(locks.equals(expected), "unexpected fixture locks or owners");
  }
}
