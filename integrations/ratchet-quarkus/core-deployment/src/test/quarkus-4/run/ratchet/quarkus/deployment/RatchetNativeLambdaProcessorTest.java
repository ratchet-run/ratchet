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
package run.ratchet.quarkus.deployment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.quarkus.bootstrap.classloading.MemoryClassPathElement;
import io.quarkus.bootstrap.classloading.QuarkusClassLoader;
import io.quarkus.deployment.builditem.ApplicationIndexBuildItem;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.GeneratedResourceBuildItem;
import io.quarkus.deployment.builditem.nativeimage.LambdaReflectionBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;
import java.io.IOException;
import java.io.Serializable;
import java.lang.invoke.SerializedLambda;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.jboss.jandex.CompositeIndex;
import org.jboss.jandex.Index;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.SerializableCheckedRunnable;
import run.ratchet.quarkus.runtime.RegisterJobSubmitter;

class RatchetNativeLambdaProcessorTest {

  @Test
  void tracksLexicalMethodsOverloadsAndMarkerInterfaces() throws Exception {
    var entries = RatchetLambdaMetadata.scan(bytes(Fixture.class)).methods();
    var metadata =
        entries.stream()
            .map(
                item ->
                    item.getDeclaringMethod()
                        + Arrays.toString(item.getParameterTypes())
                        + Set.of(item.getInterfaces()).stream().sorted().toList())
            .collect(Collectors.toSet());
    assertEquals(
        Set.of(
            "reference[][run.ratchet.api.SerializableCheckedRunnable]",
            "reference[int, java.lang.String[]][run.ratchet.api.SerializableCheckedRunnable]",
            "marked[][java.lang.Runnable,"
                + " run.ratchet.quarkus.deployment.RatchetNativeLambdaProcessorTest$Marker]",
            "twice[][run.ratchet.api.SerializableCheckedRunnable]"),
        metadata);
    assertTrue(
        entries.stream()
            .allMatch(item -> item.getDeclaringClass().equals(Fixture.class.getName())));
  }

  @Test
  void skipsCompilerDeserializeReplayAndOrdinaryNonSerializableLambdas() throws Exception {
    var entries = RatchetLambdaMetadata.scan(bytes(Fixture.class)).methods();
    assertEquals(4, entries.size());
    assertTrue(
        entries.stream()
            .noneMatch(item -> item.getDeclaringMethod().equals("$deserializeLambda$")));
    assertTrue(RatchetLambdaMetadata.scan(bytes(PlainFixture.class)).methods().isEmpty());
  }

  @Test
  void detectsInitializerLambdasForCapturingClassRegistration() throws Exception {
    var constructor = RatchetLambdaMetadata.scan(bytes(ConstructorFixture.class));
    var staticInitializer = RatchetLambdaMetadata.scan(bytes(StaticInitializerFixture.class));

    assertTrue(constructor.initializerLambda());
    assertTrue(staticInitializer.initializerLambda());
    assertTrue(constructor.methods().isEmpty());
    assertTrue(staticInitializer.methods().isEmpty());
    assertFalse(RatchetLambdaMetadata.scan(bytes(Fixture.class)).initializerLambda());
    assertFalse(RatchetLambdaMetadata.scan(bytes(PlainFixture.class)).initializerLambda());
  }

  @Test
  void ordinaryJvmWriteReplaceReportsSameLexicalOwnerAndFunctionalInterface() throws Exception {
    Serializable target = Fixture.reference();
    var method = target.getClass().getDeclaredMethod("writeReplace");
    method.setAccessible(true);
    var serialized = (SerializedLambda) method.invoke(target);
    assertEquals(Fixture.class.getName().replace('.', '/'), serialized.getCapturingClass());
    assertEquals(
        "run/ratchet/api/SerializableCheckedRunnable", serialized.getFunctionalInterfaceClass());
    assertEquals("ordinaryWork", serialized.getImplMethodName());
  }

  @Test
  void keepsApplicationAndDependencyScopeAndReadsOnlyRuntimeBytes() throws IOException {
    var application =
        Index.of(Fixture.class, ConstructorFixture.class, StaticInitializerFixture.class);
    var dependencies = Index.of(IndexedSubmitter.class, AnnotatedSubmitter.class, Unrelated.class);
    var combined = CompositeIndex.create(application, dependencies);
    var thread = Thread.currentThread();
    var parent = thread.getContextClassLoader();
    var nonRuntime =
        new MemoryClassPathElement(Map.of(resource(Fixture.class), new byte[] {0}), false);
    var runtime =
        new MemoryClassPathElement(
            Map.of(
                resource(Fixture.class), bytes(Fixture.class),
                resource(ConstructorFixture.class), bytes(ConstructorFixture.class),
                resource(StaticInitializerFixture.class), bytes(StaticInitializerFixture.class),
                resource(IndexedSubmitter.class), bytes(IndexedSubmitter.class),
                resource(AnnotatedSubmitter.class), bytes(AnnotatedSubmitter.class),
                resource(Unrelated.class), bytes(Unrelated.class)),
            true);
    var lambdas = new ArrayList<LambdaReflectionBuildItem>();
    var resources = new ArrayList<NativeImageResourceBuildItem>();
    var generated = new ArrayList<GeneratedResourceBuildItem>();
    try (var loader =
        QuarkusClassLoader.builder("metadata-probe", parent, false)
            .addNormalPriorityElement(nonRuntime)
            .addNormalPriorityElement(runtime)
            .build()) {
      thread.setContextClassLoader(loader);
      new RatchetNativeLambdaProcessor()
          .lambdaMetadata(
              new ApplicationIndexBuildItem(application),
              new CombinedIndexBuildItem(combined, combined),
              lambdas::add,
              resources::add,
              generated::add);
    } finally {
      thread.setContextClassLoader(parent);
    }
    assertEquals(6, lambdas.size());
    assertEquals(
        Set.of(
            Fixture.class.getName(),
            IndexedSubmitter.class.getName(),
            AnnotatedSubmitter.class.getName()),
        lambdas.stream()
            .map(LambdaReflectionBuildItem::getDeclaringClass)
            .collect(Collectors.toSet()));
    assertEquals(
        Set.of(
            resource(Fixture.class),
            resource(ConstructorFixture.class),
            resource(StaticInitializerFixture.class),
            resource(IndexedSubmitter.class),
            resource(AnnotatedSubmitter.class)),
        resources.stream()
            .flatMap(item -> item.getResources().stream())
            .collect(Collectors.toSet()));
    assertEquals(1, generated.size());
    var generatedConfig = generated.getFirst();
    assertEquals(
        RatchetNativeLambdaProcessor.INITIALIZER_LAMBDAS_CONFIG, generatedConfig.getName());
    assertEquals(
        "{\"types\":[],\"lambdaCapturingTypes\":[{\"name\":\""
            + ConstructorFixture.class.getName()
            + "\"},{\"name\":\""
            + StaticInitializerFixture.class.getName()
            + "\"}]}",
        new String(generatedConfig.getData(), StandardCharsets.UTF_8));
  }

  private static String resource(Class<?> type) {
    return type.getName().replace('.', '/') + ".class";
  }

  private static byte[] bytes(Class<?> type) throws IOException {
    try (var stream = type.getResourceAsStream("/" + type.getName().replace('.', '/') + ".class")) {
      assertNotNull(stream);
      return stream.readAllBytes();
    }
  }

  interface Marker {}

  static final class Fixture {
    static SerializableCheckedRunnable reference() {
      return Fixture::ordinaryWork;
    }

    static SerializableCheckedRunnable reference(int ignored, String[] ignoredArray) {
      return Fixture::ordinaryWork;
    }

    static Runnable marked() {
      return (Runnable & Serializable & Marker) Fixture::ordinaryWork;
    }

    static SerializableCheckedRunnable[] twice() {
      return new SerializableCheckedRunnable[] {Fixture::ordinaryWork, Fixture::secondWork};
    }

    static void ordinaryWork() {}

    static void secondWork() {}
  }

  static final class ConstructorFixture {
    final SerializableCheckedRunnable instance;

    ConstructorFixture(String ignored) {
      instance = Fixture::secondWork;
    }
  }

  static final class StaticInitializerFixture {
    static final Runnable STATIC = (Runnable & Serializable) Fixture::ordinaryWork;
  }

  static final class PlainFixture {
    static Runnable reference() {
      return Fixture::ordinaryWork;
    }
  }

  static final class IndexedSubmitter {
    JobSchedulerService scheduler;

    SerializableCheckedRunnable reference() {
      return Fixture::ordinaryWork;
    }
  }

  @RegisterJobSubmitter
  static final class AnnotatedSubmitter {
    static SerializableCheckedRunnable reference() {
      return Fixture::ordinaryWork;
    }
  }

  static final class Unrelated {
    static SerializableCheckedRunnable reference() {
      return Fixture::ordinaryWork;
    }
  }
}
