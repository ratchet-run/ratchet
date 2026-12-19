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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobContext;
import run.ratchet.api.Recurring;

class RecurringMethodsTest {

  @Test
  void discoversRecurringMethodDeclaredOnSuperclass() throws Exception {
    Method inherited = Parent.class.getDeclaredMethod("run");

    assertEquals(
        Map.of(inherited, inherited.getAnnotation(Recurring.class)),
        RecurringMethods.find(Child.class));
  }

  @Test
  void annotatedOverrideIsDiscoveredOnceUsingSubclassMethod() throws Exception {
    Method override = OverridingChild.class.getDeclaredMethod("run");

    assertEquals(
        Map.of(override, override.getAnnotation(Recurring.class)),
        RecurringMethods.find(OverridingChild.class));
    assertEquals("child", RecurringMethods.find(OverridingChild.class).get(override).id());
  }

  @Test
  void skipsAnnotatedBridgeAndSyntheticMethods() throws Exception {
    // A generic parameter creates a bridge with a distinct signature, so deduplication alone
    // cannot hide a missing bridge/synthetic filter.
    assertTrue(
        Arrays.stream(GenericChild.class.getDeclaredMethods())
            .anyMatch(
                method ->
                    method.isBridge()
                        && method.isSynthetic()
                        && method.isAnnotationPresent(Recurring.class)));
    Method concrete = GenericChild.class.getDeclaredMethod("run", String.class);

    Map<Method, Recurring> discovered = RecurringMethods.find(GenericChild.class);

    assertEquals(Map.of(concrete, concrete.getAnnotation(Recurring.class)), discovered);
    assertFalse(discovered.keySet().stream().anyMatch(Method::isBridge));
    assertFalse(discovered.keySet().stream().anyMatch(Method::isSynthetic));
  }

  @Test
  void overrideWithoutTheAnnotationInheritsItFromTheSuperclass() throws Exception {
    assertFound(SilentChild.class, SilentChild.class.getMethod("run"), "parent");
  }

  @Test
  void findsTheAnnotationOnAnInterfaceMethodAndReturnsTheClassMethod() throws Exception {
    assertFound(Implementation.class, Implementation.class.getMethod("run"), "contract");
  }

  @Test
  void findsAnInheritedDefaultMethod() throws Exception {
    assertFound(InheritsDefault.class, DefaultContract.class.getMethod("run"), "default");
  }

  @Test
  void findsInterfacesOfTheSuperclassAndParentInterfaces() throws Exception {
    assertFound(ImplementationChild.class, ImplementationChild.class.getMethod("run"), "contract");
    assertFound(
        ChildContractImplementation.class,
        ChildContractImplementation.class.getMethod("run"),
        "contract");
  }

  @Test
  void annotationOnTheClassBeatsTheInterface() throws Exception {
    assertFound(AnnotatedBoth.class, AnnotatedBoth.class.getMethod("run"), "class");
  }

  @Test
  void annotationOnTheSuperclassBeatsTheInterface() throws Exception {
    assertFound(ParentAndContract.class, ParentAndContract.class.getMethod("run"), "parent");
  }

  @Test
  void childInterfaceBeatsItsParentInAnyOrder() throws Exception {
    assertFound(ParentFirst.class, ParentFirst.class.getMethod("run"), "redeclared");
    assertFound(ChildFirst.class, ChildFirst.class.getMethod("run"), "redeclared");
  }

  @Test
  void genericInterfaceMethodResolvesToTheMethodThatTakesTheContext() throws Exception {
    assertFound(
        GenericImplementation.class,
        GenericImplementation.class.getMethod("run", JobContext.class),
        "generic-contract");
  }

  @Test
  void genericInterfaceMethodNeverPicksAnUnrelatedOverload() throws Exception {
    assertFound(
        GenericWithOverload.class,
        GenericContract.class.getMethod("run", Object.class),
        "generic-contract");
  }

  @Test
  void staticInterfaceMethodDoesNotPassItsAnnotationToAnInstanceMethod() throws Exception {
    assertFound(UnrelatedToStatic.class, StaticContract.class.getMethod("run"), "static");
  }

  @Test
  void unrelatedInterfacesWithEqualAnnotationsAreOneMethod() throws Exception {
    assertFound(SameTwice.class, SameTwice.class.getMethod("run"), "contract");
  }

  @Test
  void unrelatedInterfacesWithDifferentAnnotationsAreRejected() {
    var failure =
        assertThrows(IllegalStateException.class, () -> RecurringMethods.find(Conflicting.class));

    for (Class<?> type : List.of(Conflicting.class, Contract.class, OtherContract.class)) {
      assertTrue(failure.getMessage().contains(type.getName()), failure.getMessage());
    }
  }

  @Test
  void annotationOnTheClassSettlesAnInterfaceConflict() throws Exception {
    assertFound(SettledConflict.class, SettledConflict.class.getMethod("run"), "settled");
  }

  private static void assertFound(Class<?> beanClass, Method method, String id) {
    Map<Method, Recurring> found = RecurringMethods.find(beanClass);
    assertEquals(Set.of(method), found.keySet());
    assertEquals(id, found.get(method).id());
  }

  static class Parent {
    @Recurring(id = "parent", cron = "0 0/5 * * * ?")
    public void run() {}
  }

  static class Child extends Parent {}

  static class OverridingChild extends Parent {
    @Override
    @Recurring(id = "child", cron = "0 0/10 * * * ?")
    public void run() {}
  }

  static class GenericParent<T> {
    public void run(T value) {}
  }

  static class GenericChild extends GenericParent<String> {
    @Override
    @Recurring(id = "generic", cron = "0 0/5 * * * ?")
    public void run(String value) {}
  }

  static class SilentChild extends Parent {
    @Override
    public void run() {}
  }

  interface Contract {
    @Recurring(id = "contract", cron = "0 0/5 * * * ?")
    void run();
  }

  interface SameContract {
    @Recurring(id = "contract", cron = "0 0/5 * * * ?")
    void run();
  }

  interface OtherContract {
    @Recurring(id = "other", cron = "0 0/5 * * * ?")
    void run();
  }

  interface SilentChildContract extends Contract {}

  interface RedeclaredContract extends Contract {
    @Override
    @Recurring(id = "redeclared", cron = "0 0/5 * * * ?")
    void run();
  }

  interface DefaultContract {
    @Recurring(id = "default", cron = "0 0/5 * * * ?")
    default void run() {}
  }

  interface GenericContract<T> {
    @Recurring(id = "generic-contract", cron = "0 0/5 * * * ?")
    void run(T value);
  }

  static class Implementation implements Contract {
    @Override
    public void run() {}
  }

  static class ImplementationChild extends Implementation {}

  static class ChildContractImplementation implements SilentChildContract {
    @Override
    public void run() {}
  }

  static class InheritsDefault implements DefaultContract {}

  static class AnnotatedBoth implements Contract {
    @Override
    @Recurring(id = "class", cron = "0 0/5 * * * ?")
    public void run() {}
  }

  static class ParentAndContract extends Parent implements Contract {
    @Override
    public void run() {}
  }

  static class ParentFirst implements Contract, RedeclaredContract {
    @Override
    public void run() {}
  }

  static class ChildFirst implements RedeclaredContract, Contract {
    @Override
    public void run() {}
  }

  static class GenericImplementation implements GenericContract<JobContext> {
    @Override
    public void run(JobContext context) {}
  }

  static class GenericWithOverload implements GenericContract<String> {
    @Override
    public void run(String value) {}

    public void run(JobContext unrelated) {}
  }

  interface StaticContract {
    @Recurring(id = "static", cron = "0 0/5 * * * ?")
    static void run() {}
  }

  static class UnrelatedToStatic implements StaticContract {
    public void run() {}
  }

  static class SameTwice implements Contract, SameContract {
    @Override
    public void run() {}
  }

  static class Conflicting implements Contract, OtherContract {
    @Override
    public void run() {}
  }

  static class SettledConflict implements Contract, OtherContract {
    @Override
    @Recurring(id = "settled", cron = "0 0/5 * * * ?")
    public void run() {}
  }
}
