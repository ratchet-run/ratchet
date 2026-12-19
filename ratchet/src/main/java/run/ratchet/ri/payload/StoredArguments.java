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
package run.ratchet.ri.payload;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.entity.JobPayload;

/**
 * Restores the stored arguments of a submission the way a worker does, and refuses those that fail
 * or that come back as another type than the method declares.
 */
public final class StoredArguments {
  // JSON preserves these scalar values and the worker handles numeric conversions itself.
  private static final Set<Class<?>> SIMPLE =
      Set.of(
          String.class,
          Boolean.class,
          Byte.class,
          Short.class,
          Integer.class,
          Long.class,
          Float.class,
          Double.class,
          BigDecimal.class);

  private static final String ADVICE =
      "Declare a concrete class that the PayloadSerializer can restore, or pass simple values such"
          + " as an id.";

  private StoredArguments() {}

  public static void requireRestorable(JobPayload payload, ClassPolicy policy) {
    if (payload.args() == null || payload.args().stream().noneMatch(StoredArguments::needsCheck)) {
      return;
    }
    String call = payload.target() + "." + payload.method();
    JobPayloadConverter converter = new JobPayloadConverter();
    JobPayload stored;
    try {
      // Creation validation prepared the plain JSON, so this does not serialize the payload again.
      stored = converter.convertToEntityAttribute(converter.convertToDatabaseColumn(payload));
    } catch (RuntimeException failure) {
      throw new IllegalArgumentException("Cannot read the stored payload for " + call);
    }
    if (stored == null || stored.args() == null || stored.args().size() != payload.args().size()) {
      throw new IllegalArgumentException("Cannot read the stored payload for " + call);
    }
    Type[] types = ResultArgument.method(payload).getGenericParameterTypes();
    Class<?> target = ResultArgument.targetClass(payload);
    for (int i = 0; i < payload.args().size(); i++) {
      Object submitted = payload.args().get(i);
      if (!needsCheck(submitted)) continue;
      Type type = types[i];
      String argument = "Argument " + (i + 1) + " of " + call + " (" + type.getTypeName() + ")";
      Object restored = restore(stored, i, types, policy, argument);
      String mismatch = mismatch(type, restored, target);
      if (mismatch == null) mismatch = lostThroughVariable(type, target, submitted, restored);
      if (mismatch != null) {
        throw new IllegalArgumentException(
            argument + ": a worker would receive " + mismatch + ". " + ADVICE);
      }
    }
  }

  private static boolean needsCheck(Object value) {
    return value != null && !SIMPLE.contains(value.getClass());
  }

  private static Object restore(
      JobPayload stored, int index, Type[] types, ClassPolicy policy, String argument) {
    // Isolate the argument so even serializer failures have a position.
    Object[] args = new Object[types.length];
    args[index] = stored.args().get(index);
    JobPayload single =
        new JobPayload(
            stored.target(),
            stored.method(),
            stored.methodDescriptor(),
            stored.isStatic(),
            Arrays.asList(args),
            stored.runtimeArgIndexes());
    try {
      return ArgumentMaterializer.materialize(single, types, PayloadSerializerHolder.get(), policy)
          .args()
          .get(index);
    } catch (SecurityException failure) {
      throw new SecurityException(
          argument
              + ": the class policy does not allow a worker to restore this type. Allow every class"
              + " in the type, or pass simple values.");
    } catch (RuntimeException failure) {
      // Serializer messages can contain argument values. Never forward messages or causes.
      Throwable cause = failure;
      for (int depth = 0; cause.getCause() != null && depth < 64; depth++) cause = cause.getCause();
      throw new IllegalArgumentException(
          argument
              + " cannot be read back from storage ("
              + cause.getClass().getName()
              + "). "
              + ADVICE);
    }
  }

  /**
   * A type variable that the target class does not bind says nothing about the value, so a map or
   * list can be what the method expects. Only a value that was not text, such as a UUID, and that
   * comes back as a String is described.
   */
  private static String lostThroughVariable(
      Type type, Class<?> target, Object submitted, Object restored) {
    return type instanceof TypeVariable<?> variable
            && binding(variable, target) == null
            && restored instanceof String
            && !(submitted instanceof CharSequence)
        ? insteadOf(restored, submitted.getClass())
        : null;
  }

  /** Describes the first value that contradicts its declared type, or returns null. */
  private static String mismatch(Type type, Object value, Class<?> target) {
    if (value == null) return null;
    if (type instanceof WildcardType wildcard) {
      return mismatch(wildcard.getUpperBounds()[0], value, target);
    }
    if (type instanceof TypeVariable<?> variable) {
      Type binding = binding(variable, target);
      return mismatch(binding != null ? binding : variable.getBounds()[0], value, target);
    }
    if (type instanceof Class<?> raw) {
      return ArgumentMaterializer.boxed(raw).isInstance(value) ? null : insteadOf(value, raw);
    }
    if (!(type instanceof ParameterizedType parameter)) return null;
    Class<?> raw = (Class<?>) parameter.getRawType();
    if (!raw.isInstance(value)) return insteadOf(value, raw);
    Type[] arguments = parameter.getActualTypeArguments();
    boolean standard = raw.getName().startsWith("java.util.");
    if (value instanceof Collection<?> elements
        && arguments.length == 1
        && (raw == Iterable.class || standard)) {
      return firstMismatch(arguments[0], elements, target);
    }
    if (value instanceof Map<?, ?> map && arguments.length == 2 && standard) {
      String key = firstMismatch(arguments[0], map.keySet(), target);
      return key != null ? key : firstMismatch(arguments[1], map.values(), target);
    }
    return null;
  }

  private static String firstMismatch(Type type, Collection<?> values, Class<?> target) {
    for (Object value : values) {
      String mismatch = mismatch(type, value, target);
      if (mismatch != null) return mismatch;
    }
    return null;
  }

  private static String insteadOf(Object value, Class<?> expected) {
    return value.getClass().getName() + " instead of " + expected.getName();
  }

  /** The type that the target class gives a variable of one of its supertypes, or null. */
  private static Type binding(TypeVariable<?> variable, Class<?> target) {
    if (!(variable.getGenericDeclaration() instanceof Class<?> owner)
        || !owner.isAssignableFrom(target)) {
      return null;
    }
    Map<TypeVariable<?>, Type> bindings = new HashMap<>();
    while (target != owner) {
      Type parent = ResultArgument.parentType(target, owner);
      if (!(parent instanceof ParameterizedType generic)) {
        target = (Class<?>) parent;
        continue;
      }
      target = (Class<?>) generic.getRawType();
      TypeVariable<?>[] variables = target.getTypeParameters();
      Type[] arguments = generic.getActualTypeArguments();
      for (int i = 0; i < variables.length; i++) {
        bindings.put(variables[i], bindings.getOrDefault(arguments[i], arguments[i]));
      }
    }
    Type binding = bindings.get(variable);
    return binding instanceof TypeVariable<?> ? null : binding;
  }
}
