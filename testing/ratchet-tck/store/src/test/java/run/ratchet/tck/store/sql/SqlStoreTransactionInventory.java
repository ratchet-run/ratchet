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
package run.ratchet.tck.store.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.transaction.Transactional.TxType;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.spi.JobRetryStore.ClaimRetry;

/** Reviewed inventory shared by the bundled stores' wrapper characterization tests. */
public final class SqlStoreTransactionInventory {
  public static final String RESOURCE = "run/ratchet/tck/store/sql/store-transactions.txt";

  private SqlStoreTransactionInventory() {}

  public record Pin(Method method, TxType transaction, boolean inheritedDefault) {
    public void assertRollbackRules(Predicate<Throwable> rollsBack) {
      var name = method.getName();
      assertEquals(
          !name.equals("create"),
          rollsBack.test(new BusinessKeyReservationConflictException("key")),
          method::toString);
      assertEquals(
          !name.equals("create") && !name.equals("createOrAdvance"),
          rollsBack.test(new DuplicateIdempotencyKeyException("key")),
          method::toString);
      assertEquals(true, rollsBack.test(new IllegalStateException()), method::toString);
      assertEquals(false, rollsBack.test(new IOException()), method::toString);
    }

    public boolean capabilityLookup() {
      return method.getName().equals("capability");
    }

    /** Primitive and reference placeholders used only when an observer intercepts the call. */
    public Object[] arguments() {
      if (method.getName().equals("retryClaim")) {
        return new Object[] {new ClaimRetry(UUID.randomUUID(), 1, 0, false, null, Instant.EPOCH)};
      }
      return Arrays.stream(method.getParameterTypes())
          .map(
              t ->
                  t.isPrimitive()
                      ? Array.get(Array.newInstance(t, 1), 0)
                      : t == Class.class ? Runnable.class : null)
          .toArray();
    }
  }

  public static Class<?> composite() throws ClassNotFoundException {
    return Class.forName("run.ratchet.store.sql.api.SqlJobStore");
  }

  public static Map<String, Pin> pins(Class<?> composite) throws IOException {
    Map<String, Method> methods = new TreeMap<>();
    for (Method method : composite.getMethods()) {
      if (Modifier.isStatic(method.getModifiers())) continue;
      String signature =
          method.getName()
              + Arrays.stream(method.getParameterTypes())
                  .map(Class::getSimpleName)
                  .collect(Collectors.joining(",", "(", ")"));
      assertNull(methods.put(signature, method), "Ambiguous SPI signature " + signature);
    }
    Map<String, Pin> pins = new TreeMap<>();
    try (var reader =
        new BufferedReader(
            new InputStreamReader(
                Objects.requireNonNull(
                    SqlStoreTransactionInventory.class
                        .getClassLoader()
                        .getResourceAsStream(RESOURCE)),
                StandardCharsets.UTF_8))) {
      for (String line : reader.lines().filter(s -> !s.startsWith("#")).toList()) {
        String[] parts = line.split(" ");
        Method method = methods.get(parts[0]);
        assertNotNull(method, parts[0]);
        assertTrue(
            parts.length == 2 || parts.length == 3 && parts[2].equals("inherited-default"), line);
        var pin = new Pin(method, TxType.valueOf(parts[1]), parts.length == 3);
        assertNull(pins.put(parts[0], pin), "Duplicate pin " + line);
      }
    }
    assertEquals(methods.keySet(), pins.keySet(), composite::getName);
    return pins;
  }
}
