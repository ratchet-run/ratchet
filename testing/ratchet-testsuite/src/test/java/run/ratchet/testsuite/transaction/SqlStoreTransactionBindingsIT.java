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
package run.ratchet.testsuite.transaction;

import static org.junit.jupiter.api.Assertions.*;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.Extension;
import jakarta.enterprise.inject.spi.ProcessObserverMethod;
import jakarta.inject.Inject;
import jakarta.interceptor.AroundInvoke;
import jakarta.interceptor.Interceptor;
import jakarta.interceptor.InvocationContext;
import jakarta.transaction.TransactionSynchronizationRegistry;
import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import jakarta.transaction.UserTransaction;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.sql.CdiStoreTransactionProbe;
import run.ratchet.tck.store.sql.SqlStoreCompletionTransaction;
import run.ratchet.tck.store.sql.SqlStoreTransactionInventory;
import run.ratchet.testsuite.app.TestTransactionRunner;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
public class SqlStoreTransactionBindingsIT extends BaseRatchetIT {

  @Deployment
  public static WebArchive deployment() {
    String db = System.getProperty("ratchet.test.db.type", "mysql");
    String server = System.getProperty("testsuite.profile", "wildfly-managed");
    WebArchive archive =
        RatchetArchiveBuilder.create()
            .addRatchetDependencies(server, db)
            .addClasses(
                CdiStoreTransactionProbe.class,
                SqlStoreTransactionInventory.class,
                SqlStoreTransactionInventory.Pin.class,
                SqlStoreCompletionTransaction.class,
                LifecycleProbe.class,
                Required.class,
                RequiresNew.class,
                Mandatory.class)
            .addStoreInfrastructure()
            .addBeansXml()
            .build()
            .addAsResource(SqlStoreTransactionInventory.RESOURCE);
    if (server.equals("glassfish-managed")) {
      archive
          .addClass(StoreOnlyDeployment.class)
          .addAsServiceProvider(Extension.class, StoreOnlyDeployment.class);
    }
    return archive;
  }

  @Inject JobStore store;
  @Inject Instance<LifecycleProbe> lifecycle;
  @Inject UserTransaction userTransaction;
  @Inject TestTransactionRunner caller;

  private static String database() {
    return System.getProperty("ratchet.test.db.type", "mysql");
  }

  private static TransactionSynchronizationRegistry registry() throws NamingException {
    return InitialContext.doLookup("java:comp/TransactionSynchronizationRegistry");
  }

  private CdiStoreTransactionProbe probe() throws NamingException {
    return new CdiStoreTransactionProbe(store, registry());
  }

  /**
   * GlassFish creates application interceptors against a component naming context. During the
   * scheduler's context-initialization observer that context is still absent. In this test WAR,
   * leave the SQL store proxy's first use to the test request. The ordinary lifecycle deployments
   * continue starting their workers on context initialization.
   */
  public static class StoreOnlyDeployment implements Extension {
    void omitWorkerStartup(@Observes ProcessObserverMethod<?, ?> event) {
      var method = event.getAnnotatedMethod().getJavaMember();
      if (method
              .getDeclaringClass()
              .getName()
              .equals("run.ratchet.ri.cdi.internal.DefaultRatchetLifecycle")
          && method.getName().equals("onStartup")) {
        event.veto();
      }
    }
  }

  @Dependent
  public static class LifecycleProbe {
    Object onConstruction;

    @PostConstruct
    @Transactional(TxType.NOT_SUPPORTED)
    void initialize() {
      try {
        onConstruction = registry().getTransactionKey();
      } catch (NamingException e) {
        throw new IllegalStateException(e);
      }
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
  void completionSelfCallsJoinTheOwner() throws NamingException {
    probe().checkCompletion(caller::runRollbackOnly);
  }

  @Test
  void resolvesEveryStoreMethodInsideRealJtaBoundary() throws Exception {
    probe().checkBindings(database(), caller::runRollbackOnly);
  }

  @Test
  void honorsRollbackExceptionsOnCreateAndCreateOrAdvance() throws Exception {
    probe().checkRollbackExceptions(database(), userTransaction);
  }

  @Interceptor
  @Transactional(TxType.REQUIRED)
  @Priority(Interceptor.Priority.APPLICATION)
  public static class Required {
    @AroundInvoke
    Object observe(InvocationContext context) throws Exception {
      return CdiStoreTransactionProbe.intercept(context, TxType.REQUIRED);
    }
  }

  @Interceptor
  @Transactional(TxType.REQUIRES_NEW)
  @Priority(Interceptor.Priority.APPLICATION)
  public static class RequiresNew {
    @AroundInvoke
    Object observe(InvocationContext context) throws Exception {
      return CdiStoreTransactionProbe.intercept(context, TxType.REQUIRES_NEW);
    }
  }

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
