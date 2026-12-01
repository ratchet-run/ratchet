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
package run.ratchet.spring.boot.autoconfigure.jpa;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import run.ratchet.tck.store.sql.SqlStoreTransactionInventory;

class SqlStoreTransactionAttributesTest {
  @ParameterizedTest
  @ValueSource(strings = {"Mysql", "Oracle", "Postgresql", "Sqlserver"})
  void resolvesEveryStoreSpiSignature(String vendor) throws Exception {
    var source = new AnnotationTransactionAttributeSource();
    var composite = SqlStoreTransactionInventory.composite(vendor);
    var implementation = Class.forName(composite.getName() + "Impl");
    for (var entry : SqlStoreTransactionInventory.pins(composite).entrySet()) {
      var pin = entry.getValue();
      var attribute = source.getTransactionAttribute(pin.method(), implementation);
      if (pin.inheritedDefault()) {
        assertNull(attribute, entry.getKey());
      } else {
        assertNotNull(attribute, entry.getKey());
        pin.assertRollbackRules(attribute::rollbackOn);
        assertEquals(
            TransactionDefinition.class.getField("PROPAGATION_" + pin.transaction()).getInt(null),
            attribute.getPropagationBehavior(),
            entry.getKey());
      }
    }
  }
}
