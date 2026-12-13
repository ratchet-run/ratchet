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
package run.ratchet.quarkus.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.quarkus.hibernate.orm.PersistenceUnit;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import java.util.List;
import run.ratchet.quarkus.it.app.DemoNote;

abstract class SeedAssertions {
  static final String APPLICATION_SCRIPT = "quarkus.hibernate-orm.data-management.init-script";
  static final String RATCHET_SCRIPT = "quarkus.hibernate-orm.\"ratchet\".data-management.init-script";

  @Inject EntityManager app;

  @Inject
  @PersistenceUnit("ratchet")
  EntityManager ratchet;

  void assertSeeds(String... expected) {
    assertFalse(ratchet.getMetamodel().getEntities().isEmpty());
    var note = app.find(DemoNote.class, 99L);
    assertNotNull(note);
    assertEquals("application seed", note.text);

    // Neither script deduplicates audit rows. A second execution must be observable.
    assertEquals(
        List.of(expected),
        app.createNativeQuery("select origin from seed_audit order by origin").getResultList());
  }
}
