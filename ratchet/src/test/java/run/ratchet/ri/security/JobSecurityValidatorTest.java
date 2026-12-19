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
package run.ratchet.ri.security;

import static org.junit.jupiter.api.Assertions.*;

import java.net.URL;
import java.net.URLClassLoader;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobContext;
import run.ratchet.ri.cdi.RecurringMethodInvoker;
import run.ratchet.ri.security.TargetLookup.Status;
import run.ratchet.store.entity.JobPayload;

class JobSecurityValidatorTest {

  static final AtomicInteger CLINIT_COUNTER = new AtomicInteger();
  private static final String THIS_PACKAGE = "run.ratchet.ri.security.";

  @Test
  void allowedClassAndPublicMethodPasses() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    JobPayload payload =
        new JobPayload(SampleTarget.class.getName(), "doWork", "()V", false, List.of(), null);
    assertDoesNotThrow(() -> validator.validate(payload));
  }

  @Test
  void disallowedClassThrowsSecurityException() {
    JobSecurityValidator validator = validatorAllowing("com.trusted.");
    JobPayload payload =
        new JobPayload(SampleTarget.class.getName(), "doWork", "()V", false, List.of(), null);
    assertThrows(SecurityException.class, () -> validator.validate(payload));
  }

  @Test
  void nullPayloadThrowsSecurityException() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    assertThrows(SecurityException.class, () -> validator.validate(null));
  }

  @Test
  void nullTargetClassThrowsSecurityException() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    JobPayload payload = new JobPayload(null, "doWork", "()V", false, List.of(), null);
    assertThrows(SecurityException.class, () -> validator.validate(payload));
  }

  @Test
  void emptyTargetClassThrowsSecurityException() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    JobPayload payload = new JobPayload("", "doWork", "()V", false, List.of(), null);

    SecurityException ex = assertThrows(SecurityException.class, () -> validator.validate(payload));

    assertTrue(ex.getMessage().contains("target class cannot be null or empty"));
  }

  @Test
  void nonPublicMethodThrowsSecurityException() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    JobPayload payload =
        new JobPayload(SampleTarget.class.getName(), "secretMethod", "()V", false, List.of(), null);
    SecurityException ex = assertThrows(SecurityException.class, () -> validator.validate(payload));
    assertEquals("Only public methods can be scheduled as jobs.", ex.getMessage());
    assertFalse(ex.getMessage().contains("private"));
    assertFalse(ex.getMessage().contains("secretMethod"));
  }

  @Test
  void nonExistentMethodThrowsSecurityExceptionWithReflectiveCause() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    JobPayload payload =
        new JobPayload(SampleTarget.class.getName(), "noSuchMethod", "()V", false, List.of(), null);

    SecurityException ex = assertThrows(SecurityException.class, () -> validator.validate(payload));

    assertInstanceOf(NoSuchMethodException.class, ex.getCause());
  }

  @Test
  void publicMethodWithArgInAllowedPackagePasses() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    JobPayload payload =
        new JobPayload(
            SampleTarget.class.getName(),
            "doWorkWithArg",
            "(Ljava/lang/String;)V",
            false,
            List.of("hello"),
            null);
    assertDoesNotThrow(() -> validator.validate(payload));
  }

  @Test
  void recurringDispatchShimPassesEvenWhenItsOwnPackageIsNotAllowlisted() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    JobPayload payload =
        new JobPayload(
            RecurringMethodInvoker.class.getName(),
            "invoke",
            "(Ljava/lang/String;Ljava/lang/String;Z)V",
            false,
            List.of(SampleTarget.class.getName(), "doWork", false),
            null);

    assertDoesNotThrow(() -> validator.validate(payload));
  }

  @Test
  void rejectionDoesNotFireStaticInitializer() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    int before = CLINIT_COUNTER.get();
    JobPayload payload =
        new JobPayload(
            THIS_PACKAGE + "JobSecurityValidatorTest$SideEffectingTarget",
            "secretMethod",
            "()V",
            false,
            List.of(),
            null);

    assertThrows(SecurityException.class, () -> validator.validate(payload));
    assertEquals(
        before, CLINIT_COUNTER.get(), "<clinit> must not fire on a class whose validation fails");
  }

  @Test
  void allowedClassWithNonPublicMethodDoesNotFireStaticInitializer() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    int before = CLINIT_COUNTER.get();
    JobPayload payload =
        new JobPayload(
            SideEffectingTarget.class.getName(), "secretMethod", "()V", false, List.of(), null);

    SecurityException ex = assertThrows(SecurityException.class, () -> validator.validate(payload));

    assertEquals("Only public methods can be scheduled as jobs.", ex.getMessage());
    assertEquals(
        before,
        CLINIT_COUNTER.get(),
        "<clinit> must not fire when an allowed class fails method visibility validation");
  }

  @Test
  void validatesWithExecutionLoaderRatherThanBeanConstructionLoader() throws Exception {
    ClassLoader application = Thread.currentThread().getContextClassLoader();
    try (URLClassLoader foreign = new URLClassLoader(new URL[0], null)) {
      Thread.currentThread().setContextClassLoader(foreign);
      JobSecurityValidator validator;
      try {
        validator = validatorAllowing(THIS_PACKAGE);
      } finally {
        Thread.currentThread().setContextClassLoader(application);
      }
      validator.validate(
          new JobPayload(SampleTarget.class.getName(), "doWork", "()V", false, List.of(), null));
    }
  }

  private static JobPayload call(String target, String method, String descriptor) {
    return new JobPayload(target, method, descriptor, false, List.of(), null);
  }

  private static JobPayload recurring(Object... args) {
    return new JobPayload(
        RecurringMethodInvoker.class.getName(),
        "invoke",
        "(Ljava/lang/String;Ljava/lang/String;Z)V",
        false,
        Arrays.asList(args),
        null);
  }

  @Test
  void lookUpTellsMissingCodeFromRefusedCode() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    String target = SampleTarget.class.getName();

    assertEquals(Status.PRESENT, validator.lookUp(call(target, "doWork", "()V")).status());
    assertEquals(
        Status.MISSING_CLASS,
        validator.lookUp(call(THIS_PACKAGE + "AddedLater", "run", "()V")).status());
    assertEquals(
        Status.MISSING_METHOD, validator.lookUp(call(target, "addedLater", "()V")).status());
    assertEquals(
        Status.MISSING_METHOD,
        validator.lookUp(call(target, "doWork", "(Lcom/example/AddedLater;)V")).status());
    assertEquals(Status.REFUSED, validator.lookUp(call(target, "secretMethod", "()V")).status());
    assertEquals(
        Status.REFUSED, validator.lookUp(call("com.example.AddedLater", "run", "()V")).status());
    assertEquals(Status.REFUSED, validator.lookUp(call("", "run", "()V")).status());
    assertEquals(Status.REFUSED, validator.lookUp(null).status());
  }

  @Test
  void classThatCannotBeLinkedIsBrokenAndKeepsItsError() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    JobPayload payload = call(SampleTarget.class.getName(), "doWork", "()V");
    var broken = new NoClassDefFoundError("com/example/Superclass");
    ClassLoader application = Thread.currentThread().getContextClassLoader();
    Thread.currentThread()
        .setContextClassLoader(
            new ClassLoader(application) {
              @Override
              protected Class<?> loadClass(String name, boolean resolve)
                  throws ClassNotFoundException {
                if (name.equals(SampleTarget.class.getName())) throw broken;
                return super.loadClass(name, resolve);
              }
            });
    try {
      TargetLookup found = validator.lookUp(payload);
      assertEquals(Status.BROKEN, found.status());
      assertFalse(found.missing());
      assertSame(broken, found.failure());
      assertSame(
          broken, assertThrows(NoClassDefFoundError.class, () -> validator.validate(payload)));
    } finally {
      Thread.currentThread().setContextClassLoader(application);
    }
  }

  @Test
  void lookUpDoesNotFireStaticInitializer() {
    int before = CLINIT_COUNTER.get();

    assertEquals(
        Status.MISSING_METHOD,
        validatorAllowing(THIS_PACKAGE)
            .lookUp(call(SideEffectingTarget.class.getName(), "addedLater", "()V"))
            .status());

    assertEquals(before, CLINIT_COUNTER.get());
  }

  @Test
  void recurringBodyIsLookedUpLikeTheDispatcherFindsIt() {
    JobSecurityValidator validator = validatorAllowing(THIS_PACKAGE);
    String bean = RecurringTarget.class.getName();

    for (Object[] args :
        List.of(
            new Object[] {bean, "returnsValue", false},
            new Object[] {bean, "takesContext", true})) {
      assertEquals(Status.PRESENT, validator.lookUpRecurringBody(recurring(args)).status());
    }
    // The stored call takes a context and this version of the method does not, or the reverse.
    for (Object[] args :
        List.of(
            new Object[] {bean, "returnsValue", true},
            new Object[] {bean, "takesContext", false},
            new Object[] {bean, "addedLater", false})) {
      assertEquals(Status.MISSING_METHOD, validator.lookUpRecurringBody(recurring(args)).status());
    }
    assertEquals(
        Status.MISSING_CLASS,
        validator
            .lookUpRecurringBody(recurring(THIS_PACKAGE + "AddedLater", "run", false))
            .status());
    for (Object[] args :
        List.of(
            new Object[] {"com.example.AddedLater", "run", false},
            new Object[] {bean, "hidden", false},
            new Object[] {},
            new Object[] {bean, "returnsValue"},
            new Object[] {null, null, null},
            new Object[] {1, 2, 3})) {
      assertEquals(Status.REFUSED, validator.lookUpRecurringBody(recurring(args)).status());
    }
    assertEquals(
        Status.REFUSED,
        validator
            .lookUpRecurringBody(
                new JobPayload(
                    RecurringMethodInvoker.class.getName(), "invoke", "()V", false, null, null))
            .status());
  }

  private JobSecurityValidator validatorAllowing(String... prefixes) {
    PackagePrefixClassPolicy policy = new PackagePrefixClassPolicy(Set.of(prefixes));
    return new JobSecurityValidator(policy);
  }

  public static class SampleTarget {
    public void doWork() {}

    public void doWorkWithArg(String arg) {}

    private void secretMethod() {}
  }

  public static class RecurringTarget {
    public String returnsValue() {
      return "ignored";
    }

    public void takesContext(JobContext context) {}

    void hidden() {}
  }

  public static class SideEffectingTarget {
    static {
      JobSecurityValidatorTest.CLINIT_COUNTER.incrementAndGet();
    }

    private void secretMethod() {}
  }
}
