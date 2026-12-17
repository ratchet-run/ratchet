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
import java.util.List;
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
        || (result instanceof ParameterizedType from
            && parameter instanceof ParameterizedType to
            && from.getRawType().equals(to.getRawType())
            && concrete(from)
            && concrete(to)
            && !Arrays.equals(from.getActualTypeArguments(), to.getActualTypeArguments()))) {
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

  private static boolean concrete(Type type) {
    return type instanceof Class<?>
        || (type instanceof ParameterizedType p
            && Arrays.stream(p.getActualTypeArguments()).allMatch(ResultArgument::concrete))
        || (type instanceof GenericArrayType array && concrete(array.getGenericComponentType()));
  }
}
