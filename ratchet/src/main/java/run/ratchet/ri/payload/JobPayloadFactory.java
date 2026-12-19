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

import java.io.Serializable;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.SerializedLambda;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.jboss.logging.Logger;
import run.ratchet.ri.payload.LambdaBytecodeAnalyzer.InspectionResult;
import run.ratchet.ri.payload.LambdaBytecodeAnalyzer.InvocationStep;
import run.ratchet.ri.payload.LambdaBytecodeAnalyzer.RuntimeParameter;
import run.ratchet.spi.JobInvocation;
import run.ratchet.store.entity.JobPayload;

/**
 * Creates {@link JobPayload} instances from lambda expressions by analyzing their bytecode.
 * Supports method references, static/instance calls, and captured variables. Lambdas must be {@link
 * Serializable} and contain exactly one method invocation.
 *
 * <p>Class names read here come from JVM {@link SerializedLambda} metadata for caller-local
 * lambdas. This factory only extracts the invocation shape; {@code JobSecurityValidator} applies
 * the configured class policy before jobs are persisted or executed.
 *
 * @see JobPayload
 * @see LambdaBytecodeAnalyzer
 */
public final class JobPayloadFactory {

  private static final Logger log = Logger.getLogger(JobPayloadFactory.class);

  /**
   * Fully-qualified name of the framework's coordination-only placeholder target ({@code
   * run.ratchet.ri.util.JobPlaceholders}). Payloads pointing here are constructed internally (e.g.
   * batch-parent rows), never invoke user code, and so are not subject to the application {@code
   * ClassPolicy}.
   */
  static final String COORDINATION_PLACEHOLDER_TARGET = "run.ratchet.ri.util.JobPlaceholders";

  /**
   * Fully-qualified name of the framework's recurring dispatch shim ({@code
   * run.ratchet.ri.cdi.RecurringMethodInvoker}). Kept as a string so this payload package does not
   * depend on the CDI package. Payloads pointing here are framework-created by {@code
   * RecurringJobProcessor}; {@code RecurringMethodInvoker.invoke()} performs its own {@code
   * ClassPolicy} check against the real annotated bean class before dispatching.
   */
  static final String RECURRING_DISPATCH_TARGET = "run.ratchet.ri.cdi.RecurringMethodInvoker";

  private static final JobPayload NOOP =
      new JobPayload(COORDINATION_PLACEHOLDER_TARGET, "noop", "()V", true, List.of(), null);

  private static final ClassValue<ConcurrentMap<MethodLookupKey, VisibilityVerdict>>
      VISIBILITY_CACHE = reflectionCache();

  private static final ClassValue<ConcurrentMap<MethodLookupKey, Boolean>>
      FUNCTIONAL_INTERFACE_METHOD_CACHE = reflectionCache();

  /**
   * Maximum depth for unwrapping nested functional-interface adapter lambdas (e.g. a {@code
   * SerializableFunction} composed with another). Chosen empirically to cover all practical
   * composition depths we have observed while bounding worst-case analysis cost; pathological
   * deeper chains resolve to the outermost reachable invocation.
   */
  private static final int MAX_FUNCTIONAL_ADAPTER_UNWRAP_DEPTH = 4;

  private JobPayloadFactory() {}

  /** Creates a {@link JobPayload} from a lambda. */
  public static JobPayload fromLambda(Serializable lambda) {
    return fromInvocation(toInvocation(lambda));
  }

  /**
   * Creates a {@link JobPayload} from a lambda, binding {@code runtimeArgs} to unresolved parameter
   * slots.
   */
  public static JobPayload fromLambda(Serializable lambda, List<Object> runtimeArgs) {
    return fromInvocation(toInvocation(lambda, runtimeArgs));
  }

  public static JobInvocation toInvocation(Serializable lambda, List<Object> runtimeArgs) {
    Objects.requireNonNull(lambda, "Lambda must not be null");
    Objects.requireNonNull(runtimeArgs, "Runtime args must not be null");
    return toInvocationInternal(lambda, runtimeArgs, false, true);
  }

  public static JobInvocation toInvocation(Serializable lambda) {
    Objects.requireNonNull(lambda, "Lambda must not be null");
    return toInvocationInternal(lambda, List.of(), false, true);
  }

  /** Creates a workflow condition whose SAM parameter may be a no-argument receiver. */
  public static JobPayload fromConditionLambda(Serializable lambda) {
    Objects.requireNonNull(lambda, "Lambda must not be null");
    return fromInvocation(toInvocationInternal(lambda, List.of(), true, true));
  }

  private static JobInvocation toInvocationInternal(
      Serializable lambda, List<Object> runtimeArgs, boolean condition, boolean evaluate) {
    SerializedLambda sl = toSerializedLambda(lambda);
    InspectionResult inspection = LambdaBytecodeAnalyzer.inspect(sl);

    if (inspection.steps().size() != 1) {
      throw new IllegalArgumentException(
          singleInvocationError(lambda, inspection.steps().size(), sl, runtimeArgs, condition));
    }

    inspection.requireInvocationResult();
    InvocationStep step = resolveNestedFunctionalInvocation(inspection.last());
    if (condition
        && step.receiver() instanceof RuntimeParameter receiver
        && receiver.index() == 0
        && step.arguments().isEmpty()) {
      // `r -> r.isOk()` calls a no-arg method on the first parameter. That is the same shape as
      // the unbound reference `Result::isOk`, which workflow conditions invoke on their argument.
      step =
          new InvocationStep(
              step.ownerInternalName(),
              step.methodName(),
              step.methodDescriptor(),
              step.isStatic(),
              step.arguments(),
              null);
    }
    if (step.receiver() instanceof RuntimeParameter) {
      throw new IllegalArgumentException(
          step.methodName() + ": " + receiverError(runtimeArgs, condition));
    }
    if (LambdaBytecodeAnalyzer.isNewInstance(step.receiver())) {
      throw new IllegalArgumentException(
          "The lambda calls "
              + internalNameToFqcn(step.ownerInternalName())
              + "."
              + step.methodName()
              + " on an object it creates. A job stores only the class, the method and the"
              + " arguments, so the object never reaches the worker. Inject the bean and call"
              + " the method on it, or pass the data as arguments.");
    }
    rejectNonPublicMethod(step);
    step =
        new InvocationStep(
            step.ownerInternalName(),
            step.methodName(),
            step.methodDescriptor(),
            step.isStatic(),
            mergeInvocationArguments(step, runtimeArgs),
            step.receiver());
    LambdaBytecodeAnalyzer.requireResolved(step);
    List<Object> args =
        new ArrayList<>(
            evaluate
                ? LambdaBytecodeAnalyzer.evaluateArguments(
                    step.arguments(), step.methodDescriptor())
                : step.arguments());
    List<Integer> indexes = new ArrayList<>(args.size());
    for (int i = 0; i < args.size(); i++) {
      if (args.get(i) instanceof RuntimeParameter param) {
        indexes.add(param.index());
        args.set(i, null);
      } else {
        indexes.add(null);
      }
    }

    return new JobInvocation(
        internalNameToFqcn(step.ownerInternalName()),
        step.methodName(),
        step.methodDescriptor(),
        step.isStatic(),
        args,
        indexes);
  }

  /** Internal submission path: creation checks target policy before running constructors. */
  static JobInvocation deferredInvocation(Serializable lambda, List<Object> runtimeArgs) {
    Objects.requireNonNull(lambda, "Lambda must not be null");
    Objects.requireNonNull(runtimeArgs, "Runtime args must not be null");
    return toInvocationInternal(lambda, runtimeArgs, false, false);
  }

  /** Internal condition path with the same deferred-construction boundary as job tasks. */
  public static JobPayload deferredConditionPayload(Serializable lambda) {
    return fromInvocation(toInvocationInternal(lambda, List.of(), true, false));
  }

  /** Resolves construction plans after target policy validation, before argument validation. */
  public static JobPayload evaluateArguments(JobPayload payload) {
    if (payload == null || !LambdaBytecodeAnalyzer.hasDeferredArguments(payload.args()))
      return payload;
    List<Object> args =
        LambdaBytecodeAnalyzer.evaluateArguments(payload.args(), payload.methodDescriptor());
    return new JobPayload(
        payload.target(),
        payload.method(),
        payload.methodDescriptor(),
        payload.isStatic(),
        args,
        payload.runtimeArgIndexes());
  }

  public static JobPayload fromInvocation(JobInvocation invocation) {
    Objects.requireNonNull(invocation, "Invocation must not be null");
    return new JobPayload(
        invocation.targetClass(),
        invocation.methodName(),
        invocation.methodDescriptor(),
        invocation.staticMethod(),
        invocation.arguments(),
        invocation.runtimeArgIndexes());
  }

  public static JobPayload noop() {
    return NOOP;
  }

  /**
   * Returns true if {@code payload} targets the framework's internal coordination placeholder. Such
   * payloads — the batch-parent {@link #noop()} — are framework-constructed and never invoke user
   * code, so the persist-time {@code ClassPolicy} gate does not apply to them.
   */
  public static boolean isCoordinationPlaceholder(JobPayload payload) {
    return payload != null && COORDINATION_PLACEHOLDER_TARGET.equals(payload.target());
  }

  /**
   * Returns true if {@code payload} targets the framework's internal recurring dispatch shim. The
   * shim is allowed through framework class-policy gates because it never decides the user target
   * itself: {@code RecurringMethodInvoker.invoke()} validates the real annotated bean class against
   * the configured {@code ClassPolicy} before invoking it.
   */
  public static boolean isRecurringDispatchShim(JobPayload payload) {
    return payload != null && isRecurringDispatchShim(payload.target());
  }

  /** String overload for call sites that only have the target class name. */
  public static boolean isRecurringDispatchShim(String className) {
    return RECURRING_DISPATCH_TARGET.equals(className);
  }

  private static String receiverError(List<Object> runtimeArgs, boolean condition) {
    if (condition) {
      return "The condition calls a method on its parameter with an unsupported receiver shape; "
          + "only a no-argument method on parameter 0 is supported. Pass the parameter straight "
          + "to one public condition method instead.";
    }
    if (!runtimeArgs.isEmpty()) {
      return "The batch action calls a method on its item parameter, which Ratchet cannot persist."
          + " Pass the item straight to one public method instead, e.g. item ->"
          + " service.refresh(item), and call methods on the item inside that method.";
    }
    return "The callback calls a method on its own parameter, "
        + "which Ratchet cannot persist. "
        + CALLBACK_GUIDANCE;
  }

  /** Rejects slots on task payloads, whose invocation supplies no runtime parameters. */
  public static JobPayload requireTaskArguments(JobPayload payload) {
    if (payload.runtimeArgIndexes() != null) {
      throw new IllegalArgumentException(
          "The payload declares runtime parameter slots (runtimeArgIndexes) but a job task receives"
              + " no runtime arguments; supply every argument in the invocation");
    }
    return payload;
  }

  private static final String CALLBACK_GUIDANCE =
      "Use a method reference such as Handler::onFailure, or pass the parameters straight to "
          + "one public method, e.g. (ctx, error) -> handler.onFailure(ctx, error), and do the "
          + "work on ctx/error inside that method. Callbacks such as onSuccess/onFailure cannot "
          + "call methods on ctx or error inside the lambda.";

  private static String singleInvocationError(
      Serializable lambda,
      int stepCount,
      SerializedLambda sl,
      List<Object> runtimeArgs,
      boolean condition) {
    String message =
        """
        Job scheduler requires exactly one method invocation (method reference or single method call). Found %s invocations in lambda: %s.

        For complex multi-step logic, create a dedicated method in a CDI bean and reference it:
          scheduler.enqueue(() -> myService.processComplexJob(args)).submit();

        See SerializableCheckedRunnable JavaDoc for examples and workarounds.\
        """
            .formatted(stepCount, lambda);
    return MethodTypeDesc.ofDescriptor(sl.getInstantiatedMethodType()).parameterCount() > 0
        ? message + "\n\n" + receiverError(runtimeArgs, condition)
        : message;
  }

  private static String internalNameToFqcn(String internal) {
    return internal.replace('/', '.');
  }

  private static void rejectNonPublicMethod(InvocationStep step) {
    String className = internalNameToFqcn(step.ownerInternalName());
    Class<?> targetClass;
    try {
      targetClass = Class.forName(className, false, Thread.currentThread().getContextClassLoader());
    } catch (ClassNotFoundException e) {
      // Target class cannot be loaded from this context — we cannot verify visibility, but we do
      // not want to block scheduling on a reflective lookup miss. The invocation path will surface
      // a clearer error at execution time if the class is genuinely missing.
      log.debugf(e, "Cannot load %s for visibility check; skipping", className);
      return;
    }

    MethodLookupKey key = new MethodLookupKey(step.methodName(), step.methodDescriptor());
    VisibilityVerdict verdict =
        VISIBILITY_CACHE
            .get(targetClass)
            .computeIfAbsent(key, ignored -> resolveVisibility(targetClass, key));

    if (!verdict.publicOrUnknown()) {
      throw new IllegalArgumentException(
          "Cannot schedule "
              + verdict.visibility()
              + " method '"
              + step.methodName()
              + "' in "
              + className
              + ". "
              + "The job scheduler invokes methods via reflection, so only public methods are "
              + "supported. Change the method visibility to public.");
    }
  }

  private static VisibilityVerdict resolveVisibility(Class<?> targetClass, MethodLookupKey key) {
    Method matched =
        Arrays.stream(targetClass.getDeclaredMethods())
            .filter(
                method ->
                    method.getName().equals(key.methodName())
                        && MethodDescriptors.of(method).equals(key.methodDescriptor()))
            .findFirst()
            .orElse(null);

    if (matched == null || Modifier.isPublic(matched.getModifiers())) {
      return VisibilityVerdict.PUBLIC_OR_UNKNOWN;
    }

    String visibility =
        Modifier.isPrivate(matched.getModifiers())
            ? "private"
            : Modifier.isProtected(matched.getModifiers()) ? "protected" : "package-private";
    return new VisibilityVerdict(false, visibility);
  }

  private static InvocationStep resolveNestedFunctionalInvocation(InvocationStep initialStep) {
    InvocationStep resolved = initialStep;

    for (int i = 0; i < MAX_FUNCTIONAL_ADAPTER_UNWRAP_DEPTH; i++) {
      InvocationStep next = unwrapFunctionalAdapterInvocation(resolved);
      if (next == null || next.equals(resolved)) {
        return resolved;
      }
      resolved = next;
    }

    return resolved;
  }

  private static InvocationStep unwrapFunctionalAdapterInvocation(InvocationStep step) {
    if (step.isStatic() || !isSerializableFunctionalInterfaceMethod(step)) {
      return null;
    }
    if (!(step.receiver() instanceof Serializable receiverLambda)) {
      return null;
    }

    SerializedLambda nestedSerializedLambda = tryToSerializedLambda(receiverLambda);
    if (nestedSerializedLambda == null) {
      return null;
    }

    InspectionResult nestedInvocation = LambdaBytecodeAnalyzer.inspect(nestedSerializedLambda);
    if (nestedInvocation.steps().size() != 1) {
      throw new IllegalArgumentException(
          singleInvocationError(
              receiverLambda,
              nestedInvocation.steps().size(),
              nestedSerializedLambda,
              step.arguments(),
              false));
    }

    nestedInvocation.requireInvocationResult();
    InvocationStep nestedStep = nestedInvocation.last();
    List<Object> mergedArguments = mergeInvocationArguments(nestedStep, step.arguments());

    return new InvocationStep(
        nestedStep.ownerInternalName(),
        nestedStep.methodName(),
        nestedStep.methodDescriptor(),
        nestedStep.isStatic(),
        mergedArguments,
        nestedStep.receiver());
  }

  private static List<Object> mergeInvocationArguments(
      InvocationStep nestedStep, List<Object> wrapperArgs) {
    /*
     * Runtime parameter markers bind by functional parameter index first, including markers passed
     * through another adapter. Literal nulls and unresolved values are never substitution slots.
     */
    MethodTypeDesc nestedType = MethodTypeDesc.ofDescriptor(nestedStep.methodDescriptor());

    // Target method takes no arguments — wrapperArgs are loop variables or other
    // values the lambda never forwards, so drop them rather than leak into the payload.
    if (nestedType.parameterCount() == 0) {
      return List.of();
    }

    if (wrapperArgs.isEmpty()) {
      return nestedStep.arguments();
    }

    List<Object> nestedArgs = nestedStep.arguments();
    if (nestedArgs.isEmpty()) {
      return new ArrayList<>(wrapperArgs);
    }

    List<Object> merged = new ArrayList<>(nestedArgs);
    for (int i = 0; i < merged.size(); i++) {
      if (merged.get(i) instanceof RuntimeParameter param
          && param.index() >= 0
          && param.index() < wrapperArgs.size()) {
        merged.set(
            i,
            LambdaBytecodeAnalyzer.toParameterType(
                wrapperArgs.get(param.index()), nestedType.parameterType(i)));
      }
    }

    return merged;
  }

  private static boolean isSerializableFunctionalInterfaceMethod(InvocationStep step) {
    String ownerClassName = internalNameToFqcn(step.ownerInternalName());
    Class<?> ownerClass;
    try {
      ownerClass =
          Class.forName(ownerClassName, false, Thread.currentThread().getContextClassLoader());
    } catch (ClassNotFoundException e) {
      return false;
    }
    MethodLookupKey key = new MethodLookupKey(step.methodName(), step.methodDescriptor());
    return FUNCTIONAL_INTERFACE_METHOD_CACHE
        .get(ownerClass)
        .computeIfAbsent(
            key, ignored -> resolveSerializableFunctionalInterfaceMethod(ownerClass, key));
  }

  private static boolean resolveSerializableFunctionalInterfaceMethod(
      Class<?> ownerClass, MethodLookupKey key) {
    if (!ownerClass.isInterface() || !Serializable.class.isAssignableFrom(ownerClass)) {
      return false;
    }

    int matchingAbstractMethods = 0;
    for (Method method : ownerClass.getMethods()) {
      if (method.getDeclaringClass() == Object.class
          || !Modifier.isAbstract(method.getModifiers())) {
        continue;
      }
      if (method.getName().equals(key.methodName())
          && MethodDescriptors.of(method).equals(key.methodDescriptor())) {
        matchingAbstractMethods++;
      }
    }

    return matchingAbstractMethods == 1;
  }

  private record MethodLookupKey(String methodName, String methodDescriptor) {}

  private record VisibilityVerdict(boolean publicOrUnknown, String visibility) {
    private static final VisibilityVerdict PUBLIC_OR_UNKNOWN = new VisibilityVerdict(true, null);
  }

  /**
   * Creates a cache whose entries are tied to the defining class without strongly retaining its
   * deployment classloader.
   */
  private static <V> ClassValue<ConcurrentMap<MethodLookupKey, V>> reflectionCache() {
    return new ClassValue<>() {
      @Override
      protected ConcurrentMap<MethodLookupKey, V> computeValue(Class<?> type) {
        return new ConcurrentHashMap<>();
      }
    };
  }

  private static SerializedLambda tryToSerializedLambda(Serializable value) {
    try {
      return toSerializedLambda(value);
    } catch (IllegalStateException e) {
      log.debugf(
          e,
          "Failed to unwrap nested lambda receiver %s; treating it as a regular receiver",
          value.getClass().getName());
      return null;
    }
  }

  private static SerializedLambda toSerializedLambda(Serializable lambda) {
    return LambdaSerialization.toSerializedLambda(
        lambda, "Unable to serialise lambda -- did you forget to make it Serializable?");
  }
}
