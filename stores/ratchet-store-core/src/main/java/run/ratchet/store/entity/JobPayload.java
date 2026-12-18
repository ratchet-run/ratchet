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

import jakarta.json.bind.annotation.JsonbCreator;
import java.io.Serializable;
import java.lang.constant.ClassDesc;
import java.lang.constant.MethodTypeDesc;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Serializable payload describing a method invocation for job execution.
 *
 * @param target target class name
 * @param method target method name
 * @param methodDescriptor JVM method descriptor
 * @param isStatic whether the target method is static
 * @param args stored invocation arguments
 * @param runtimeArgIndexes indexes of functional-interface parameters, aligned with args; null
 *     entries identify stored values. Runtime slots contain null in args. A follow-up's result slot
 *     is filled and persisted when its predecessor completes; other runtime values are never
 *     persisted. This field is omitted from JSON when null.
 */
public record JobPayload(
    String target,
    String method,
    String methodDescriptor,
    boolean isStatic,
    List<Object> args,
    List<Integer> runtimeArgIndexes)
    implements Serializable {

  // Deliberately not compact: javac 21+ marks compact-constructor parameters as mandated,
  // so JDK 17 reflection reports raw generic types to JSON-B (issue #294).
  @JsonbCreator
  public JobPayload(
      String target,
      String method,
      String methodDescriptor,
      boolean isStatic,
      List<Object> args,
      List<Integer> runtimeArgIndexes) {
    this.target = target;
    this.method = method;
    this.methodDescriptor = methodDescriptor;
    this.isStatic = isStatic;
    // Runtime slots hold null, so the copy must allow null elements (List.copyOf does not).
    this.args = args == null ? null : Collections.unmodifiableList(new ArrayList<>(args));
    this.runtimeArgIndexes =
        runtimeArgIndexes == null || runtimeArgIndexes.stream().allMatch(index -> index == null)
            ? null
            : Collections.unmodifiableList(new ArrayList<>(runtimeArgIndexes));
  }

  private static final Map<Character, Class<?>> PRIMITIVE_TYPES =
      Map.of(
          'Z', boolean.class,
          'B', byte.class,
          'C', char.class,
          'S', short.class,
          'I', int.class,
          'J', long.class,
          'F', float.class,
          'D', double.class);

  private static Class<?> resolveType(ClassDesc type) throws ClassNotFoundException {
    String descriptor = type.descriptorString();
    if (type.isPrimitive()) {
      return PRIMITIVE_TYPES.get(descriptor.charAt(0));
    }
    String name = type.isArray() ? descriptor : descriptor.substring(1, descriptor.length() - 1);
    return Class.forName(
        name.replace('/', '.'), false, Thread.currentThread().getContextClassLoader());
  }

  /**
   * Extracts the parameter types from the method descriptor.
   *
   * @throws IllegalStateException if parameter types cannot be resolved
   */
  public Class<?>[] parameterTypes() {
    ClassDesc[] parameters = MethodTypeDesc.ofDescriptor(methodDescriptor).parameterArray();
    Class<?>[] clz = new Class<?>[parameters.length];
    try {
      for (int i = 0; i < parameters.length; i++) {
        clz[i] = resolveType(parameters[i]);
      }
    } catch (ClassNotFoundException e) {
      throw new IllegalStateException(
          "Cannot resolve parameter types from descriptor '" + methodDescriptor + "'", e);
    }
    return clz;
  }
}
