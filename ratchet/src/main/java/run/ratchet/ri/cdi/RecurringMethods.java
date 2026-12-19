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
package run.ratchet.ri.cdi;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jboss.logging.Logger;
import run.ratchet.api.Recurring;

/** Internal method discovery. Public only because the Spring and Micronaut integrations use it. */
public final class RecurringMethods {
  private static final Logger log = Logger.getLogger(RecurringMethods.class);

  private RecurringMethods() {}

  /** Returns the methods exposed by the bean and their effective annotations. */
  public static Map<Method, Recurring> find(Class<?> beanClass) {
    Map<Method, Recurring> methods = new LinkedHashMap<>();
    Set<String> classSignatures = new HashSet<>();
    Set<Class<?>> interfaces = new LinkedHashSet<>();
    for (Class<?> type = beanClass;
        type != null && type != Object.class;
        type = type.getSuperclass()) {
      if (type.isInterface()) {
        collectInterfaces(type, interfaces);
        break;
      }
      for (Method declared : type.getDeclaredMethods()) {
        if (declared.isBridge() || declared.isSynthetic()) continue;
        Recurring annotation = declared.getAnnotation(Recurring.class);
        if (annotation == null) continue;
        Method method = resolve(beanClass, declared);
        if (classSignatures.add(signature(method))) methods.put(method, annotation);
      }
      for (Class<?> parent : type.getInterfaces()) collectInterfaces(parent, interfaces);
    }

    Map<String, List<Method>> candidates = new LinkedHashMap<>();
    for (Class<?> type : interfaces) {
      Method[] declarations;
      try {
        declarations = type.getDeclaredMethods();
      } catch (LinkageError e) {
        log.warnf(e, "Skipping interface %s on bean %s", type.getName(), beanClass.getName());
        continue;
      }
      for (Method declared : declarations) {
        if (declared.isBridge() || declared.isSynthetic()) continue;
        if (!declared.isAnnotationPresent(Recurring.class)) continue;
        String key = signature(resolve(beanClass, declared));
        if (!classSignatures.contains(key)) {
          candidates.computeIfAbsent(key, ignored -> new ArrayList<>()).add(declared);
        }
      }
    }

    for (List<Method> group : candidates.values()) {
      List<Method> specific =
          group.stream().filter(method -> !isOverridden(method, group)).toList();
      Method first = specific.get(0);
      Recurring annotation = first.getAnnotation(Recurring.class);
      for (Method other : specific) {
        if (!annotation.equals(other.getAnnotation(Recurring.class))) {
          throw new IllegalStateException(
              ("Conflicting @Recurring annotations for %s.%s on %s and %s."
                      + " Put @Recurring on the class method to choose one.")
                  .formatted(
                      beanClass.getName(),
                      signature(first),
                      first.getDeclaringClass().getName(),
                      other.getDeclaringClass().getName()));
        }
      }
      methods.put(resolve(beanClass, first), annotation);
    }
    return methods;
  }

  private static void collectInterfaces(Class<?> type, Set<Class<?>> interfaces) {
    if (!interfaces.add(type)) return;
    for (Class<?> parent : type.getInterfaces()) collectInterfaces(parent, interfaces);
  }

  private static boolean isOverridden(Method method, List<Method> group) {
    Class<?> type = method.getDeclaringClass();
    for (Method other : group) {
      if (type != other.getDeclaringClass() && type.isAssignableFrom(other.getDeclaringClass())) {
        return true;
      }
    }
    return false;
  }

  private static String signature(Method method) {
    return method.getName() + Arrays.toString(method.getParameterTypes());
  }

  private static Method resolve(Class<?> beanClass, Method declared) {
    if (Modifier.isPrivate(declared.getModifiers()) || Modifier.isStatic(declared.getModifiers())) {
      return declared;
    }
    try {
      Method exposed = beanClass.getMethod(declared.getName(), declared.getParameterTypes());
      if (!exposed.isBridge()) return exposed;
    } catch (NoSuchMethodException ignored) {
      return declared;
    }
    // Implementing a generic method leaves a bridge with the erased parameter. With overloads, the
    // bridge does not say which one it calls, so keep the declaration and let validation report it
    // rather than schedule the wrong method.
    List<Method> targets =
        Arrays.stream(beanClass.getMethods())
            .filter(
                method ->
                    !method.isBridge()
                        && method.getName().equals(declared.getName())
                        && method.getParameterCount() == declared.getParameterCount())
            .toList();
    return targets.size() == 1 ? targets.get(0) : declared;
  }
}
