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

import static org.junit.jupiter.api.Assertions.*;

import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.interceptor.AroundInvoke;
import jakarta.interceptor.Interceptor;
import jakarta.interceptor.InvocationContext;
import jakarta.transaction.TransactionSynchronizationRegistry;
import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import jakarta.transaction.UserTransaction;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import run.ratchet.quarkus.it.tck.QuarkusRatchetTckProfile;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.sql.CdiStoreTransactionProbe;

@QuarkusTest
@QuarkusTestResource(RatchetDatabaseTestResource.class)
@TestProfile(SqlStoreTransactionBindingsTest.Profile.class)
@DisabledIfSystemProperty(named = "quarkus.datasource.db-kind", matches = "mongodb")
public class SqlStoreTransactionBindingsTest {

  public static class Profile extends QuarkusRatchetTckProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of("ratchet.test.capture-store-transaction", "true");
    }
  }

  @Inject JobStore store;
  @Inject Instance<LifecycleProbe> lifecycle;
  @Inject UserTransaction userTransaction;
  @Inject TransactionSynchronizationRegistry transactions;

  private static String database() {
    return System.getProperty("quarkus.datasource.db-kind", "postgresql");
  }

  private CdiStoreTransactionProbe probe() {
    return new CdiStoreTransactionProbe(store, transactions);
  }

  @Dependent
  public static class LifecycleProbe {
    @Inject TransactionSynchronizationRegistry registry;
    Object onConstruction;

    @PostConstruct
    @Transactional(TxType.NOT_SUPPORTED)
    void initialize() {
      onConstruction = registry.getTransactionKey();
    }
  }

  @Test
  void lifecycleCallbackKeepsCallerTransaction() throws Exception {
    probe()
        .checkLifecycle(
            database(),
            userTransaction,
            () -> {
              try (var handle = lifecycle.getHandle()) {
                return handle.get().onConstruction;
              }
            });
  }

  @Test
  void completionSelfCallsJoinTheOwner() {
    probe().checkCompletion(userTransaction);
  }

  @Test
  void resolvesEveryStoreMethodInsideRealJtaBoundary() throws Exception {
    probe().checkBindings(database(), userTransaction);
  }

  @Test
  void honorsRollbackExceptionsOnCreateAndCreateOrAdvance() throws Exception {
    probe().checkRollbackExceptions(database(), userTransaction);
  }

  @IfBuildProperty(name = "ratchet.test.capture-store-transaction", stringValue = "true")
  @Interceptor
  @Transactional(TxType.REQUIRED)
  @Priority(Interceptor.Priority.APPLICATION)
  public static class Required {
    @AroundInvoke
    Object observe(InvocationContext context) throws Exception {
      return CdiStoreTransactionProbe.intercept(context, TxType.REQUIRED);
    }
  }

  @IfBuildProperty(name = "ratchet.test.capture-store-transaction", stringValue = "true")
  @Interceptor
  @Transactional(TxType.REQUIRES_NEW)
  @Priority(Interceptor.Priority.APPLICATION)
  public static class RequiresNew {
    @AroundInvoke
    Object observe(InvocationContext context) throws Exception {
      return CdiStoreTransactionProbe.intercept(context, TxType.REQUIRES_NEW);
    }
  }

  @IfBuildProperty(name = "ratchet.test.capture-store-transaction", stringValue = "true")
  @Interceptor
  @Transactional(TxType.MANDATORY)
  @Priority(Interceptor.Priority.APPLICATION)
  public static class Mandatory {
    @AroundInvoke
    Object observe(InvocationContext context) throws Exception {
      return CdiStoreTransactionProbe.intercept(context, TxType.MANDATORY);
    }
  }
}
