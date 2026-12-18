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

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import run.ratchet.ri.security.MethodLookup;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.store.entity.JobPayload;

/** Checks one workflow edge before either job is persisted. */
public final class ResultArgument {
  private ResultArgument() {}

  public static void validate(JobPayload previous, JobPayload next, ClassPolicy policy) {
    List<Integer> slots = next.runtimeArgIndexes();
    if (slots == null
        || !slots.contains(0)
        || slots.stream().filter(Objects::nonNull).count() != 1) {
      throw new IllegalArgumentException("Expected exactly one result slot with index 0");
    }
    int index = slots.indexOf(0);
    Method producer = method(previous);
    Method consumer = method(next);
    Type parameter = consumer.getGenericParameterTypes()[index];
    ArgumentMaterializer.requireResultParameterAllowed(
        consumer.getParameterTypes()[index], parameter, policy);
    Type result = producer.getGenericReturnType();
    if (result == void.class) throw new IllegalArgumentException("Cannot pass a void result");
    if (result == Object.class || containsVariable(result)) return;

    Class<?> source = ArgumentMaterializer.boxed(producer.getReturnType());
    Class<?> target = ArgumentMaterializer.boxed(consumer.getParameterTypes()[index]);
    if (!target.isAssignableFrom(source)
        || (parameter instanceof ParameterizedType to
            && concrete(to, Map.of())
            && incompatibleArguments(result, source, target, to))) {
      throw new IllegalArgumentException(
          result.getTypeName() + " cannot be passed to " + parameter.getTypeName());
    }
  }

  private static Method method(JobPayload payload) {
    try {
      Class<?> target =
          Class.forName(payload.target(), false, Thread.currentThread().getContextClassLoader());
      Method method = MethodLookup.findMethod(target, payload);
      if (method != null) return method;
      throw new IllegalArgumentException("Missing method " + payload.method());
    } catch (ClassNotFoundException e) {
      throw new IllegalArgumentException("Missing class " + payload.target(), e);
    }
  }

  private static boolean containsVariable(Type type) {
    if (type instanceof TypeVariable<?>) return true;
    if (type instanceof GenericArrayType array) {
      return containsVariable(array.getGenericComponentType());
    }
    if (type instanceof WildcardType wildcard) {
      return Arrays.stream(wildcard.getUpperBounds()).anyMatch(ResultArgument::containsVariable)
          || Arrays.stream(wildcard.getLowerBounds()).anyMatch(ResultArgument::containsVariable);
    }
    return type instanceof ParameterizedType p
        && (containsVariable(p.getOwnerType())
            || Arrays.stream(p.getActualTypeArguments())
                .anyMatch(ResultArgument::containsVariable));
  }

  private static boolean incompatibleArguments(
      Type result, Class<?> source, Class<?> target, ParameterizedType parameter) {
    Map<TypeVariable<?>, Type> bindings = new HashMap<>();
    // Follow one assignable path. Java forbids inheriting different arguments for the same type.
    while (true) {
      if (result instanceof ParameterizedType from) {
        TypeVariable<?>[] variables = source.getTypeParameters();
        Type[] arguments = from.getActualTypeArguments();
        for (int i = 0; i < variables.length; i++) bindings.put(variables[i], arguments[i]);
      } else if (source.getTypeParameters().length != 0) {
        return false; // Raw type
      }
      if (source == target) {
        return result instanceof ParameterizedType from
            && concrete(from, bindings)
            && !matchesArguments(from, parameter, bindings);
      }
      result = parentType(source, target);
      source = (Class<?>) (result instanceof ParameterizedType p ? p.getRawType() : result);
    }
  }

  private static Type parentType(Class<?> source, Class<?> target) {
    Class<?>[] interfaces = source.getInterfaces();
    for (int i = 0; i < interfaces.length; i++) {
      if (target.isAssignableFrom(interfaces[i])) return source.getGenericInterfaces()[i];
    }
    return source.getGenericSuperclass();
  }

  private static boolean matches(Type from, Type to, Map<TypeVariable<?>, Type> bindings) {
    if (from instanceof TypeVariable<?> v) return matches(bindings.get(v), to, bindings);
    if (from instanceof GenericArrayType array) {
      Type component =
          to instanceof GenericArrayType other
              ? other.getGenericComponentType()
              : to instanceof Class<?> c ? c.getComponentType() : null;
      return matches(array.getGenericComponentType(), component, bindings);
    }
    if (from instanceof ParameterizedType p && to instanceof ParameterizedType q) {
      return p.getRawType().equals(q.getRawType())
          && (p.getOwnerType() == null || matches(p.getOwnerType(), q.getOwnerType(), bindings))
          && matchesArguments(p, q, bindings);
    }
    return from.equals(to);
  }

  private static boolean matchesArguments(
      ParameterizedType from, ParameterizedType to, Map<TypeVariable<?>, Type> bindings) {
    Type[] actual = from.getActualTypeArguments();
    Type[] expected = to.getActualTypeArguments();
    for (int i = 0; i < actual.length; i++) {
      if (!matches(actual[i], expected[i], bindings)) return false;
    }
    return true;
  }

  private static boolean concrete(Type type, Map<TypeVariable<?>, Type> bindings) {
    if (type instanceof TypeVariable<?> v) return concrete(bindings.get(v), bindings);
    return type instanceof Class<?>
        || (type instanceof ParameterizedType p
            && (p.getOwnerType() == null || concrete(p.getOwnerType(), bindings))
            && Arrays.stream(p.getActualTypeArguments()).allMatch(t -> concrete(t, bindings)))
        || (type instanceof GenericArrayType array
            && concrete(array.getGenericComponentType(), bindings));
  }
}
