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

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.function.Function;
import org.jboss.logging.Logger;
import run.ratchet.api.JobContext;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.ri.security.TargetLookup.Status;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.store.entity.JobPayload;

/**
 * Primary security gate for job execution. Enforces class-policy allowlisting, method visibility
 * (public only), and signature existence checks. Default-deny: any failure blocks execution.
 *
 * @see ClassPolicy
 * @see JobPayloadInputValidator for structural validation (non-security)
 */
@ApplicationScoped
public class JobSecurityValidator {

  private static final Logger log = Logger.getLogger(JobSecurityValidator.class);

  private final ClassPolicy classPolicy;

  // CDI proxy
  protected JobSecurityValidator() {
    this.classPolicy = null;
  }

  @Inject
  public JobSecurityValidator(ClassPolicy classPolicy) {
    this.classPolicy = classPolicy;
  }

  /**
   * @throws SecurityException if the class or method fails policy or visibility checks
   */
  public void validate(JobPayload payload) {
    TargetLookup result = lookUp(payload);
    if (result.status() == Status.PRESENT) return;
    if (result.failure() instanceof LinkageError error) throw error;
    SecurityException failure = (SecurityException) result.failure();
    if (result.status() == Status.MISSING_CLASS) {
      log.errorf(failure.getCause(), "Cannot load class %s for job execution", payload.target());
    }
    throw failure;
  }

  /**
   * Finds the payload's class and method without initializing the class. The policy is asked first,
   * so a refused class is never loaded.
   */
  public TargetLookup lookUp(JobPayload payload) {
    if (payload == null) return refused("Job payload cannot be null");
    return lookUpClass(
        payload.target(),
        JobPayloadFactory.isRecurringDispatchShim(payload),
        clazz -> lookUpMethod(clazz, payload));
  }

  /**
   * Looks up the bean and method behind a recurring dispatcher, the way the dispatcher finds them.
   * The bean has its own policy check, and its method may return a value.
   */
  public TargetLookup lookUpRecurringBody(JobPayload dispatcher) {
    List<Object> args = dispatcher == null ? null : dispatcher.args();
    if (args == null
        || args.size() != 3
        || !(args.get(0) instanceof String bean)
        || !(args.get(1) instanceof String name)
        || !(args.get(2) instanceof Boolean context)) {
      return refused("Invalid recurring dispatcher arguments");
    }
    return lookUpClass(
        bean,
        false,
        clazz -> {
          Class<?>[] parameters = context ? new Class<?>[] {JobContext.class} : new Class<?>[0];
          try {
            clazz.getMethod(name, parameters);
            return new TargetLookup(Status.PRESENT, null);
          } catch (NoSuchMethodException missing) {
            try {
              clazz.getDeclaredMethod(name, parameters);
              return refused("Only public methods can be scheduled as jobs.");
            } catch (NoSuchMethodException absent) {
              return new TargetLookup(
                  Status.MISSING_METHOD,
                  new SecurityException(
                      "Recurring method "
                          + name
                          + (context ? "(JobContext)" : "()")
                          + " not found in class "
                          + bean,
                      missing));
            }
          }
        });
  }

  private TargetLookup lookUpClass(
      String targetClass, boolean dispatcher, Function<Class<?>, TargetLookup> lookup) {
    if (targetClass == null || targetClass.isEmpty()) {
      return refused("Job payload target class cannot be null or empty");
    }
    try {
      if (!dispatcher && !classPolicy.isAllowed(targetClass)) {
        return refused("Class " + targetClass + " is not allowed for job execution.");
      }
      ClassLoader loader = Thread.currentThread().getContextClassLoader();
      Class<?> clazz =
          Class.forName(
              targetClass,
              false,
              loader != null ? loader : JobSecurityValidator.class.getClassLoader());
      return lookup.apply(clazz);
    } catch (ClassNotFoundException e) {
      return new TargetLookup(
          Status.MISSING_CLASS,
          new SecurityException(
              "Class " + targetClass + " cannot be loaded: " + e.getMessage(), e));
    } catch (LinkageError error) {
      return new TargetLookup(Status.BROKEN, error);
    } catch (SecurityException failure) {
      return new TargetLookup(Status.REFUSED, failure);
    }
  }

  private static TargetLookup refused(String message) {
    return new TargetLookup(Status.REFUSED, new SecurityException(message));
  }

  private static TargetLookup lookUpMethod(Class<?> clazz, JobPayload payload) {
    String targetClass = payload.target();
    Method method = MethodLookup.findMethod(clazz, payload);
    if (method == null) {
      Method nonPublic = MethodLookup.findDeclaredMethod(clazz, payload);
      if (nonPublic != null) {
        String visibility =
            Modifier.isPrivate(nonPublic.getModifiers())
                ? "private"
                : Modifier.isProtected(nonPublic.getModifiers()) ? "protected" : "package-private";
        log.debugf(
            "Rejected non-public job method %s.%s%s (%s)",
            targetClass, payload.method(), payload.methodDescriptor(), visibility);
        return refused("Only public methods can be scheduled as jobs.");
      }
      NoSuchMethodException missing =
          new NoSuchMethodException(
              "Method "
                  + payload.method()
                  + " with descriptor "
                  + payload.methodDescriptor()
                  + " not found in class "
                  + targetClass);
      return new TargetLookup(
          Status.MISSING_METHOD, new SecurityException(missing.getMessage(), missing));
    }

    int modifiers = method.getModifiers();
    if (!Modifier.isPublic(modifiers)) {
      log.debugf(
          "Rejected non-public job method %s.%s%s",
          targetClass, payload.method(), payload.methodDescriptor());
      return refused("Only public methods can be scheduled as jobs.");
    }

    log.debugf("Validated: %s.%s", targetClass, payload.method());
    return new TargetLookup(Status.PRESENT, null);
  }
}
