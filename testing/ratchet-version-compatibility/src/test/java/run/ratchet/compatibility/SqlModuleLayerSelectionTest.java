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
package run.ratchet.compatibility;

import static org.junit.jupiter.api.Assertions.*;

import java.io.File;
import java.lang.module.ModuleFinder;
import java.lang.reflect.AccessibleObject;
import java.lang.reflect.InvocationTargetException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Set;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SqlModuleLayerSelectionTest {
  @TempDir Path directory;

  @Test
  void externalConsumerCanBootstrapASingleDialectInItsOwnLayer() throws Exception {
    assertEquals(
        "run.ratchet.store.sql", bootstrap(Set.of("layer.consumer")).getModule().getName());
  }

  @Test
  void containerCanAccessTheInjectionAndLifecycleMembersOfTheNamedStore() throws Exception {
    var type = bootstrap(Set.of("layer.consumer"));
    assertAccessible(type.getDeclaredConstructors(), "jakarta.inject.Inject");
    assertAccessible(type.getDeclaredMethods(), "jakarta.annotation.PostConstruct");
    var emProvider =
        type.getClassLoader().loadClass("run.ratchet.store.sql.api.SqlEntityManagerProvider");
    assertAccessible(emProvider.getDeclaredFields(), "jakarta.persistence.PersistenceContext");
  }

  private static void assertAccessible(AccessibleObject[] members, String annotation) {
    // Match annotations in the child layer, whose API classes have a different loader.
    var matches =
        Arrays.stream(members)
            .filter(
                m ->
                    Arrays.stream(m.getDeclaredAnnotations())
                        .anyMatch(a -> a.annotationType().getName().equals(annotation)))
            .toList();
    assertEquals(1, matches.size(), annotation);
    matches.get(0).setAccessible(true);
  }

  @Test
  void externalConsumerSeesBothProvidersInTheDeploymentLayer() throws Exception {
    var failure =
        assertThrows(
            InvocationTargetException.class,
            () -> bootstrap(Set.of("layer.consumer", "run.ratchet.store.postgresql")));
    assertEquals(
        "Ratchet requires exactly one SQL dialect; found"
            + " [run.ratchet.store.mysql.MysqlSqlDialectProvider, "
            + "run.ratchet.store.postgresql.PostgresqlSqlDialectProvider]",
        assertInstanceOf(IllegalStateException.class, failure.getCause()).getMessage());
  }

  private Class<?> bootstrap(Set<String> roots) throws Exception {
    Path descriptor = directory.resolve("module-info.java");
    Files.writeString(
        descriptor,
        "module layer.consumer { requires run.ratchet.store.mysql; exports consumer; }");
    Path source = directory.resolve("Bootstrap.java");
    Files.writeString(
        source,
        """
        package consumer;
        import jakarta.persistence.EntityManager;
        import java.lang.reflect.Proxy;
        import run.ratchet.api.RatchetOptions;
        import run.ratchet.spi.NoOpMetricsCollector;
        import run.ratchet.store.mysql.MysqlJobStoreFactory;
        import run.ratchet.store.sql.api.SqlJobStore;
        import run.ratchet.store.spi.JobStore;
        public class Bootstrap {
          public static Class<?> run() {
            var em = (EntityManager) Proxy.newProxyInstance(Bootstrap.class.getClassLoader(),
                new Class<?>[]{EntityManager.class},
                (proxy, method, args) -> { throw new AssertionError("Unexpected DB call: " + method); });
            var options = RatchetOptions.builder()
                .store(s -> s.isolationCheckMode(RatchetOptions.IsolationCheckMode.DISABLE)
                    .mariadbSnapshotIsolationHint(false)).build();
            SqlJobStore composite = MysqlJobStoreFactory.create(em, options, new NoOpMetricsCollector());
            JobStore store = composite;
            return store.getClass();
          }
        }
        """);
    String classPath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    Path classes = Files.createDirectory(directory.resolve("consumer"));
    assertEquals(
        0,
        ToolProvider.getSystemJavaCompiler()
            .run(
                null,
                null,
                null,
                "-proc:none",
                "--module-path",
                classPath,
                "-d",
                classes.toString(),
                descriptor.toString(),
                source.toString()));
    Path[] paths =
        Arrays.stream((classes + File.pathSeparator + classPath).split(File.pathSeparator))
            .map(Path::of)
            .toArray(Path[]::new);
    var parent = ModuleLayer.boot();
    var configuration =
        parent.configuration().resolve(ModuleFinder.of(paths), ModuleFinder.of(), roots);
    // Distinct module loaders allow both packaged dialects to keep their own DDL resources.
    var host = ClassLoader.getPlatformClassLoader();
    var layer = parent.defineModulesWithManyLoaders(configuration, host);
    var entry = layer.findLoader("layer.consumer").loadClass("consumer.Bootstrap").getMethod("run");
    var previous = Thread.currentThread().getContextClassLoader();
    try {
      // The host knows nothing about its child deployment and need not switch its thread loader.
      Thread.currentThread().setContextClassLoader(host);
      return (Class<?>) entry.invoke(null);
    } finally {
      Thread.currentThread().setContextClassLoader(previous);
    }
  }
}
