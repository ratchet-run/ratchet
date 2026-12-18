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
package run.ratchet.store.entity;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.json.bind.annotation.JsonbCreator;
import java.lang.reflect.Constructor;
import java.lang.reflect.Parameter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class JobPayloadTest {

  @Test
  void runtimeIndexesAreNormalizedAndDefensivelyCopied() {
    List<Integer> indexes = new ArrayList<>(Arrays.asList(null, 0));
    JobPayload payload = new JobPayload("Target", "callback", "()V", true, List.of(), indexes);
    indexes.set(1, 3);
    assertEquals(Arrays.asList(null, 0), payload.runtimeArgIndexes());
    assertThrows(UnsupportedOperationException.class, () -> payload.runtimeArgIndexes().set(1, 2));
    assertEquals(
        null,
        new JobPayload("Target", "callback", "()V", true, List.of(), Arrays.asList(null, null))
            .runtimeArgIndexes());
    assertEquals(
        null,
        new JobPayload("Target", "callback", "()V", true, List.of(), List.of())
            .runtimeArgIndexes());
  }

  @Test
  void jsonbCreatorParametersAreNotImplicit() {
    // javac 21+ marks compact-constructor parameters as mandated, and JDK 17 reflection then
    // reports raw parameter types, so Yasson reads runtimeArgIndexes as BigDecimal (issue #294).
    List<Constructor<?>> creators =
        Arrays.stream(JobPayload.class.getDeclaredConstructors())
            .filter(constructor -> constructor.isAnnotationPresent(JsonbCreator.class))
            .toList();
    assertEquals(1, creators.size());
    assertTrue(
        Arrays.stream(creators.get(0).getParameters()).noneMatch(Parameter::isImplicit),
        "@JsonbCreator constructor must not have implicit (mandated) parameters");
  }

  @Test
  void noParams_returnsEmptyArray() {
    Class<?>[] types = payload("()V").parameterTypes();
    assertEquals(0, types.length);
  }

  @Test
  void singleInt() {
    assertArrayEquals(new Class<?>[] {int.class}, payload("(I)V").parameterTypes());
  }

  @Test
  void singleBoolean() {
    assertArrayEquals(new Class<?>[] {boolean.class}, payload("(Z)V").parameterTypes());
  }

  @Test
  void singleLong() {
    assertArrayEquals(new Class<?>[] {long.class}, payload("(J)V").parameterTypes());
  }

  @Test
  void singleDouble() {
    assertArrayEquals(new Class<?>[] {double.class}, payload("(D)V").parameterTypes());
  }

  @Test
  void stringParam() {
    assertArrayEquals(
        new Class<?>[] {String.class}, payload("(Ljava/lang/String;)V").parameterTypes());
  }

  @Test
  void intArray() {
    assertArrayEquals(new Class<?>[] {int[].class}, payload("([I)V").parameterTypes());
  }

  @Test
  void objectArray() {
    assertArrayEquals(
        new Class<?>[] {String[].class}, payload("([Ljava/lang/String;)V").parameterTypes());
  }

  @Test
  void resolvesMixedParametersWithoutResolvingReturnType() {
    Class<?>[] expected = {
      byte.class, char.class, short.class, float.class, int[][].class, String[][][].class
    };
    assertArrayEquals(
        expected,
        payload("(BCSF[[I[[[Ljava/lang/String;)Lcom/example/MissingType;").parameterTypes());
  }

  private static boolean initialized;

  private static class LazyParameter {
    static {
      initialized = true;
    }
  }

  @Test
  void resolvesWithoutInitializingParameterClass() {
    String descriptor = "(" + LazyParameter.class.descriptorString() + ")V";
    assertArrayEquals(new Class<?>[] {LazyParameter.class}, payload(descriptor).parameterTypes());
    assertFalse(initialized);
  }

  @Test
  void nullContextLoaderResolvesOnlyBootstrapClasses() {
    Thread thread = Thread.currentThread();
    ClassLoader original = thread.getContextClassLoader();
    JobPayload application = payload("(" + JobPayload.class.descriptorString() + ")V");
    try {
      thread.setContextClassLoader(null);
      assertArrayEquals(
          new Class<?>[] {String.class}, payload("(Ljava/lang/String;)V").parameterTypes());
      IllegalStateException thrown =
          assertThrows(IllegalStateException.class, application::parameterTypes);
      assertInstanceOf(ClassNotFoundException.class, thrown.getCause());
    } finally {
      thread.setContextClassLoader(original);
    }
  }

  @Test
  void multipleParams() {
    Class<?>[] expected = {int.class, String.class, double.class};
    assertArrayEquals(expected, payload("(ILjava/lang/String;D)V").parameterTypes());
  }

  @Test
  void returnTypeDoesNotAffectParams() {
    // Same params, different return type — should parse identically
    Class<?>[] fromVoid = payload("(I)V").parameterTypes();
    Class<?>[] fromString = payload("(I)Ljava/lang/String;").parameterTypes();
    assertArrayEquals(fromVoid, fromString);
  }

  @Test
  void unknownParameterTypeThrowsIllegalStateException() {
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () -> payload("(Lcom/example/MissingType;)V").parameterTypes());

    assertEquals(
        "Cannot resolve parameter types from descriptor '(Lcom/example/MissingType;)V'",
        thrown.getMessage());
    assertInstanceOf(ClassNotFoundException.class, thrown.getCause());
  }

  @Test
  void nullDescriptorThrowsRuntimeException() {
    assertThrows(RuntimeException.class, () -> payload(null).parameterTypes());
  }

  @Test
  void emptyDescriptorThrowsRuntimeException() {
    assertThrows(RuntimeException.class, () -> payload("").parameterTypes());
  }

  private JobPayload payload(String descriptor) {
    return new JobPayload("com.example.Foo", "bar", descriptor, false, List.of(), null);
  }
}
