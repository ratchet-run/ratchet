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

import java.io.IOException;
import java.io.InputStream;
import java.io.Serial;
import java.io.Serializable;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.MethodHandleInfo;
import java.lang.invoke.SerializedLambda;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.WeakHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntBinaryOperator;
import run.ratchet.ri.payload.LambdaBody.ClassLiteral;
import run.ratchet.ri.payload.LambdaBody.Constant;
import run.ratchet.ri.payload.LambdaBody.Instruction;
import run.ratchet.ri.payload.LambdaBody.Invoke;
import run.ratchet.ri.payload.LambdaBody.InvokeKind;
import run.ratchet.ri.payload.LambdaBody.Load;
import run.ratchet.ri.payload.LambdaBody.NewObject;
import run.ratchet.ri.payload.LambdaBody.Op;
import run.ratchet.ri.payload.LambdaBody.ReadField;
import run.ratchet.ri.payload.LambdaBody.Store;
import run.ratchet.ri.payload.LambdaBody.Unsupported;
import run.ratchet.spi.JobInvocation;
import run.ratchet.spi.LambdaAnalyzer;
import run.ratchet.spi.LambdaDescriptor;

/**
 * Extracts method invocations from Java lambdas. Method references use {@link SerializedLambda}
 * metadata directly. For inline lambdas, {@link LambdaBodyReader} decodes the synthetic methods
 * once per cached class. Each inspection simulates the selected {@link LambdaBody} with its own
 * captured values, local slots and operand stack.
 */
public final class LambdaBytecodeAnalyzer implements LambdaAnalyzer {

  private static final int MAX_CACHED_CLASSES_PER_LOADER = 128;

  // Keep the order of deferred values across separate simulations of a wrapper and its adapter.
  private static final AtomicLong NEXT_ORDER = new AtomicLong();

  // Bodies contain bytecode metadata, not captured arguments or application Class objects.
  // Weak loader keys allow undeployed applications to be collected; each loader is bounded.
  private static final Map<ClassLoader, Map<String, Map<String, LambdaBody>>> BYTECODE_BY_LOADER =
      new WeakHashMap<>();

  public LambdaBytecodeAnalyzer() {}

  /**
   * Analyzes a {@link SerializedLambda} and returns the method invocations it contains. Simple
   * method references are read directly from metadata; inline lambdas use the cached instructions.
   *
   * @throws IllegalStateException if no method invocations are found or the synthetic method is
   *     missing from bytecode
   */
  static InspectionResult inspect(SerializedLambda serializedLambda) {
    Objects.requireNonNull(serializedLambda, "SerializedLambda must not be null");

    // Method reference
    if (!serializedLambda.getImplMethodName().startsWith("lambda$")) {
      return new InspectionResult(List.of(handleMethodReference(serializedLambda)), false);
    }

    // Inline lambda
    return handleInlineLambda(serializedLambda);
  }

  /**
   * Bytecode keeps boolean, char, byte and short values as ints. Returns such a value as the type
   * that the parameter declares, or an unknown value if it does not fit. Any other value is
   * returned unchanged.
   */
  static Object toParameterType(Object value, ClassDesc type) {
    if (!type.isPrimitive()) return value;
    int number;
    if (value instanceof Character c) {
      number = c;
    } else if (value instanceof Integer || value instanceof Byte || value instanceof Short) {
      number = ((Number) value).intValue();
    } else {
      return value;
    }

    return switch (type.descriptorString()) {
      case "I" -> number;
      case "Z" -> number == 0 || number == 1 ? number == 1 : UnknownValue.INSTANCE;
      case "C" ->
          number >= Character.MIN_VALUE && number <= Character.MAX_VALUE
              ? (char) number
              : UnknownValue.INSTANCE;
      case "B" ->
          number >= Byte.MIN_VALUE && number <= Byte.MAX_VALUE
              ? (byte) number
              : UnknownValue.INSTANCE;
      case "S" ->
          number >= Short.MIN_VALUE && number <= Short.MAX_VALUE
              ? (short) number
              : UnknownValue.INSTANCE;
      default -> value;
    };
  }

  private static void binaryOpInt(
      Deque<Value> operandStack, Object[] capturedValues, IntBinaryOperator operation) {
    Object rightOperand =
        toParameterType(
            resolveValue(popOperand(operandStack, "reading integer operand"), capturedValues),
            ConstantDescs.CD_int);
    Object leftOperand =
        toParameterType(
            resolveValue(popOperand(operandStack, "reading integer operand"), capturedValues),
            ConstantDescs.CD_int);
    if (!(rightOperand instanceof Integer right)) {
      operandStack.push(UnknownValue.INSTANCE);
      return;
    }
    try {
      // Division by zero fails for every left operand, so 1 stands in for an unknown one.
      int result = operation.applyAsInt(leftOperand instanceof Integer left ? left : 1, right);
      operandStack.push(
          leftOperand instanceof Integer ? new ConstantValue(result) : UnknownValue.INSTANCE);
    } catch (ArithmeticException e) {
      // An unknown value would go unnoticed if nothing used the result.
      throw new IllegalArgumentException(
          "The lambda divides by zero. Check the divisor before you submit the job.", e);
    }
  }

  private static Object[] popArguments(
      Deque<Value> stack, MethodTypeDesc type, Object[] captures, String operation) {
    Object[] args = new Object[type.parameterCount()];
    for (int i = args.length - 1; i >= 0; i--) {
      Object value = resolveValue(popOperand(stack, operation), captures);
      args[i] = toParameterType(value, type.parameterType(i));
    }
    return args;
  }

  private static void handleGenericInvoke(
      Deque<Value> operandStack,
      List<InvocationStep> invocationList,
      Invoke method,
      Object[] capturedValues) {
    MethodTypeDesc type = MethodTypeDesc.ofDescriptor(method.descriptor());
    Object[] resolvedArguments =
        popArguments(operandStack, type, capturedValues, "reading invocation argument");

    Object resolvedReceiver = null;
    if (method.kind() != InvokeKind.STATIC) {
      resolvedReceiver =
          resolveValue(popOperand(operandStack, "reading invocation receiver"), capturedValues);
    }

    invocationList.add(
        new InvocationStep(
            method.owner(),
            method.name(),
            method.descriptor(),
            method.kind() == InvokeKind.STATIC,
            immutableListAllowingNulls(resolvedArguments),
            resolvedReceiver));

    if (!type.returnType().equals(ConstantDescs.CD_void)) {
      operandStack.push(InvocationResult.INSTANCE);
    }
  }

  private static InspectionResult handleInlineLambda(SerializedLambda serializedLambda) {
    String descriptor = serializedLambda.getImplMethodSignature();
    LambdaBody lambdaMethod =
        readBodies(serializedLambda.getImplClass())
            .get(serializedLambda.getImplMethodName() + descriptor);

    if (lambdaMethod == null) {
      throw new IllegalStateException(
          "Synthetic lambda method not found: " + serializedLambda.getImplMethodName());
    }

    Object[] capturedValues = new Object[serializedLambda.getCapturedArgCount()];
    for (int i = 0; i < capturedValues.length; i++) {
      capturedValues[i] = serializedLambda.getCapturedArg(i);
    }
    return simulate(lambdaMethod, descriptor, capturedValues);
  }

  @SuppressWarnings({"java:S3776", "java:S6541"})
  static InspectionResult simulate(LambdaBody body, String descriptor, Object[] capturedValues) {
    Map<Integer, Value> locals = new HashMap<>();
    int functionalIndex = 0;
    int captureIndex = 0;
    int localSlot = 0;
    if (!body.isStatic()) {
      if (capturedValues.length > 0) {
        locals.put(0, new CapturedValue(captureIndex++));
      }
      localSlot++;
    }
    for (ClassDesc type : MethodTypeDesc.ofDescriptor(descriptor).parameterList()) {
      locals.put(
          localSlot,
          captureIndex < capturedValues.length
              ? new CapturedValue(captureIndex++)
              : new RuntimeParamValue(functionalIndex++));
      localSlot +=
          type.equals(ConstantDescs.CD_long) || type.equals(ConstantDescs.CD_double) ? 2 : 1;
    }

    Deque<Value> operandStack = new ArrayDeque<>();
    List<InvocationStep> invocationList = new ArrayList<>();
    boolean returnsOtherValue = false;
    for (Instruction instruction : body.instructions()) {
      if (instruction instanceof Constant constant) {
        operandStack.push(new ConstantValue(constant.value()));
      } else if (instruction instanceof ClassLiteral literal) {
        operandStack.push(classLiteral(literal.descriptor()));
      } else if (instruction instanceof Load load) {
        operandStack.push(locals.getOrDefault(load.slot(), UnknownValue.INSTANCE));
      } else if (instruction instanceof Store store) {
        locals.put(store.slot(), popOperand(operandStack, "storing local value"));
      } else if (instruction instanceof ReadField field) {
        if (field.isStatic()) {
          operandStack.push(enumConstant(field));
        } else {
          // The field value is unknown, but the stack must stay aligned for the enclosing call,
          // such as `this.service.doWork(captured)`.
          popOperand(operandStack, "reading field receiver");
          operandStack.push(UnknownValue.INSTANCE);
        }
      } else if (instruction instanceof NewObject allocation) {
        operandStack.push(new NewInstanceMarker(allocation.owner()));
      } else if (instruction instanceof Invoke method) {
        if (method.kind() == InvokeKind.CONSTRUCTOR) {
          recordConstruction(operandStack, method, capturedValues);
        } else {
          handleGenericInvoke(operandStack, invocationList, method, capturedValues);
        }
      } else if (instruction instanceof Op op) {
        switch (op) {
          case UNKNOWN -> operandStack.push(UnknownValue.INSTANCE);
          case ADD -> binaryOpInt(operandStack, capturedValues, Integer::sum);
          case SUBTRACT -> binaryOpInt(operandStack, capturedValues, (a, b) -> a - b);
          case MULTIPLY -> binaryOpInt(operandStack, capturedValues, (a, b) -> a * b);
          case DIVIDE -> binaryOpInt(operandStack, capturedValues, (a, b) -> a / b);
          case REMAINDER -> binaryOpInt(operandStack, capturedValues, (a, b) -> a % b);
          case POP -> popOperand(operandStack, "executing POP");
          case DUP -> operandStack.push(peekOperand(operandStack, "executing DUP"));
          case RETURN -> {
            /* no stack effect */
          }
          case RETURN_VALUE -> {
            returnsOtherValue |= operandStack.poll() != InvocationResult.INSTANCE;
          }
        }
      } else {
        // Guessing the stack effect would misalign every later instruction and give silent wrong
        // answers, so fail here.
        int opcode = ((Unsupported) instruction).opcode();
        throw new UnsupportedLambdaBytecodeException(
            "Lambda analysis does not support opcode "
                + opcode
                + " (0x"
                + Integer.toHexString(opcode)
                + "). Compute the value before the lambda and capture it in a local variable,"
                + " or move the logic into one public method and call that method.");
      }
    }

    if (invocationList.isEmpty()) {
      throw new IllegalStateException(
          "Lambda body contained no method calls that could be inspected");
    }

    return new InspectionResult(List.copyOf(invocationList), returnsOtherValue);
  }

  private static InvocationStep handleMethodReference(SerializedLambda serializedLambda) {
    List<Object> capturedArguments = new ArrayList<>(serializedLambda.getCapturedArgCount());
    for (int i = 0; i < serializedLambda.getCapturedArgCount(); i++) {
      capturedArguments.add(serializedLambda.getCapturedArg(i));
    }

    boolean isStatic = serializedLambda.getImplMethodKind() == MethodHandleInfo.REF_invokeStatic;
    Object receiver = null;
    List<Object> invocationArguments = capturedArguments;
    if (!isStatic && !capturedArguments.isEmpty()) {
      receiver = capturedArguments.get(0);
      invocationArguments = capturedArguments.subList(1, capturedArguments.size());
    }

    int kind = serializedLambda.getImplMethodKind();
    if (kind == MethodHandleInfo.REF_invokeStatic
        || kind == MethodHandleInfo.REF_invokeVirtual
        || kind == MethodHandleInfo.REF_invokeInterface) {
      int targetCount =
          MethodTypeDesc.ofDescriptor(serializedLambda.getImplMethodSignature()).parameterCount();
      int functionalCount =
          MethodTypeDesc.ofDescriptor(serializedLambda.getInstantiatedMethodType())
              .parameterCount();
      int capturedCount = invocationArguments.size();
      // An unbound instance reference reserves functional parameter 0 for its receiver.
      // Static and bound references have no receiver parameter in the functional signature.
      int offset = functionalCount - (targetCount - capturedCount);
      if (!isStatic
          && serializedLambda.getCapturedArgCount() == 0
          && functionalCount == targetCount + 1) {
        receiver = new RuntimeParameter(0);
      }
      if (offset >= 0 && offset <= functionalCount && capturedCount <= targetCount) {
        invocationArguments = new ArrayList<>(invocationArguments);
        for (int j = capturedCount; j < targetCount; j++) {
          invocationArguments.add(new RuntimeParameter(offset + j - capturedCount));
        }
      }
    }

    return new InvocationStep(
        serializedLambda.getImplClass(),
        serializedLambda.getImplMethodName(),
        serializedLambda.getImplMethodSignature(),
        isStatic,
        List.copyOf(invocationArguments),
        receiver);
  }

  private static List<Object> immutableListAllowingNulls(Object[] values) {
    List<Object> copy = new ArrayList<>(values.length);
    Collections.addAll(copy, values);
    return Collections.unmodifiableList(copy);
  }

  private static void recordConstruction(Deque<Value> stack, Invoke method, Object[] captures) {
    MethodTypeDesc type = MethodTypeDesc.ofDescriptor(method.descriptor());
    Object[] args = popArguments(stack, type, captures, "reading constructor argument");
    Value receiver = popOperand(stack, "reading constructor receiver");
    if (receiver instanceof NewInstanceMarker marker && marker.desc.equals(method.owner())) {
      marker.order = NEXT_ORDER.getAndIncrement();
      marker.constructorDescriptor = method.descriptor();
      marker.arguments = immutableListAllowingNulls(args);
    }
  }

  // Inspect metadata only. In particular, never read arbitrary static fields or initialize owners.
  private static Value enumConstant(ReadField field) {
    try {
      Class<?> owner = Class.forName(field.owner().replace('/', '.'), false, analysisLoader());
      if (owner.isEnum() && owner.getDeclaredField(field.name()).isEnumConstant()) {
        return new ConstantValue(
            new EnumConstant(NEXT_ORDER.getAndIncrement(), owner, field.name()));
      }
    } catch (ReflectiveOperationException | LinkageError | SecurityException ignored) {
      // Missing native reflection metadata and inaccessible fields remain explicitly unresolved.
    } catch (Error failure) {
      if (!missingReflectionRegistration(failure)) throw failure;
    }
    return UnknownValue.INSTANCE;
  }

  private static boolean missingReflectionRegistration(Error failure) {
    // The core has no GraalVM dependency, so recognize its optional metadata error by name.
    return failure
        .getClass()
        .getName()
        .equals("org.graalvm.nativeimage.MissingReflectionRegistrationError");
  }

  private static ClassLoader analysisLoader() {
    ClassLoader loader = Thread.currentThread().getContextClassLoader();
    return loader != null ? loader : LambdaBytecodeAnalyzer.class.getClassLoader();
  }

  private static Value classLiteral(String descriptor) {
    ClassDesc type = ClassDesc.ofDescriptor(descriptor);
    String name = type.isArray() ? descriptor.replace('/', '.') : className(type);
    try {
      return new ConstantValue(Class.forName(name, false, analysisLoader()));
    } catch (ClassNotFoundException | LinkageError | SecurityException ignored) {
      return UnknownValue.INSTANCE;
    } catch (Error failure) {
      if (!missingReflectionRegistration(failure)) throw failure;
      return UnknownValue.INSTANCE;
    }
  }

  private static String className(ClassDesc type) {
    if (type.isArray()) return className(type.componentType()) + "[]";
    if (type.isPrimitive()) return type.displayName();
    String descriptor = type.descriptorString();
    return descriptor.substring(1, descriptor.length() - 1).replace('/', '.');
  }

  static boolean isNewInstance(Object receiver) {
    return receiver instanceof NewInstanceMarker;
  }

  static void requireResolved(InvocationStep step) {
    MethodTypeDesc type = MethodTypeDesc.ofDescriptor(step.methodDescriptor());
    for (int i = 0; i < step.arguments().size(); i++) {
      if (unresolved(step.arguments().get(i))) {
        throw new IllegalArgumentException(
            "The value of argument "
                + (i + 1)
                + " ("
                + className(type.parameterType(i))
                + ") of "
                + step.ownerInternalName().replace('/', '.')
                + "."
                + step.methodName()
                + " cannot be determined when the job is submitted. Compute the value before the"
                + " lambda and capture it in a local variable, or pass it as a method reference"
                + " argument. Copy static field values into a local variable first.");
      }
    }
  }

  private static boolean unresolved(Object value) {
    if (value == UnknownValue.INSTANCE) return true;
    if (value instanceof NewInstanceMarker marker) {
      return marker.arguments == null
          || marker.arguments.stream()
              .anyMatch(arg -> arg instanceof RuntimeParameter || unresolved(arg));
    }
    return false;
  }

  static boolean hasDeferredArguments(List<Object> arguments) {
    return arguments != null && arguments.stream().anyMatch(value -> value instanceof Deferred);
  }

  private static void collectDeferred(Object value, Set<Deferred> plans) {
    if (value instanceof Deferred deferred
        && plans.add(deferred)
        && deferred instanceof NewInstanceMarker marker) {
      marker.arguments.forEach(argument -> collectDeferred(argument, plans));
    }
  }

  // The existing JSON payload stores enum names; the exact parameter descriptor carries type.
  private static boolean storedByName(Object value, ClassDesc parameter) {
    return value instanceof EnumConstant constant
        && className(parameter).equals(constant.type().getName());
  }

  static List<Object> evaluateArguments(List<Object> arguments, String descriptor) {
    MethodTypeDesc type = MethodTypeDesc.ofDescriptor(descriptor);
    Set<Deferred> plans = new TreeSet<>(Comparator.comparingLong(Deferred::order));
    for (int i = 0; i < arguments.size(); i++) {
      if (!storedByName(arguments.get(i), type.parameterType(i))) {
        collectDeferred(arguments.get(i), plans);
      }
    }
    Map<Deferred, Object> results = new IdentityHashMap<>();
    for (Deferred plan : plans) {
      results.put(
          plan,
          plan instanceof NewInstanceMarker marker
              ? construct(marker, results)
              : ((EnumConstant) plan).value());
    }
    List<Object> evaluated = new ArrayList<>(arguments.size());
    for (int i = 0; i < arguments.size(); i++) {
      Object value = arguments.get(i);
      evaluated.add(
          storedByName(value, type.parameterType(i))
              ? ((EnumConstant) value).name()
              : evaluate(value, results));
    }
    return Collections.unmodifiableList(evaluated);
  }

  private static Object evaluate(Object value, Map<Deferred, Object> results) {
    return value instanceof Deferred deferred ? results.get(deferred) : value;
  }

  private static Object construct(NewInstanceMarker marker, Map<Deferred, Object> results) {
    String name = marker.desc.replace('/', '.');
    try {
      Class<?> type = Class.forName(name, false, marker.loader);
      Constructor<?> constructor =
          Arrays.stream(type.getDeclaredConstructors())
              .filter(
                  candidate -> MethodDescriptors.of(candidate).equals(marker.constructorDescriptor))
              .findFirst()
              .orElseThrow(() -> new NoSuchMethodException(marker.constructorDescriptor));
      if (!constructor.canAccess(null) && !constructor.trySetAccessible()) {
        throw new IllegalAccessException("Constructor is inaccessible");
      }
      Object[] args = marker.arguments.stream().map(arg -> evaluate(arg, results)).toArray();
      return constructor.newInstance(args);
    } catch (InvocationTargetException failure) {
      throw new IllegalArgumentException(
          "Constructor for " + name + " failed during job submission", failure.getCause());
    } catch (ReflectiveOperationException | RuntimeException | LinkageError failure) {
      throw new IllegalArgumentException(
          "Cannot construct " + name + " during job submission", failure);
    } catch (Error failure) {
      if (!missingReflectionRegistration(failure)) throw failure;
      throw new IllegalArgumentException(
          "Cannot construct "
              + name
              + " during job submission: register its constructor for native reflection",
          failure);
    }
  }

  /** A value produced at submission, in the order in which the lambda body produces it. */
  private interface Deferred {
    long order();
  }

  private record EnumConstant(long order, Class<?> type, String name) implements Deferred {
    @SuppressWarnings({"rawtypes", "unchecked"})
    Object value() {
      try {
        return Enum.valueOf((Class) type, name);
      } catch (RuntimeException | Error failure) {
        if (failure instanceof Error error
            && !(error instanceof LinkageError)
            && !missingReflectionRegistration(error)) {
          throw failure;
        }
        throw new IllegalArgumentException(
            "Cannot read " + type.getName() + "." + name + " during job submission", failure);
      }
    }
  }

  private static Value popOperand(Deque<Value> operandStack, String operation) {
    Value value = operandStack.poll();
    if (value == null) {
      throw stackUnderflow(operation);
    }
    return value;
  }

  private static Value peekOperand(Deque<Value> operandStack, String operation) {
    Value value = operandStack.peek();
    if (value == null) {
      throw stackUnderflow(operation);
    }
    return value;
  }

  private static UnsupportedLambdaBytecodeException stackUnderflow(String operation) {
    return new UnsupportedLambdaBytecodeException(
        "Malformed lambda bytecode: operand stack underflow while " + operation);
  }

  private static Map<String, LambdaBody> readBodies(String classInternalName) {
    ClassLoader contextClassLoader = analysisLoader();
    Map<String, Map<String, LambdaBody>> cache;
    synchronized (BYTECODE_BY_LOADER) {
      cache =
          BYTECODE_BY_LOADER.computeIfAbsent(
              contextClassLoader, ignored -> new LinkedHashMap<>(16, 0.75f, true));
    }
    synchronized (cache) {
      Map<String, LambdaBody> cached = cache.get(classInternalName);
      if (cached != null) {
        return cached;
      }
      Map<String, LambdaBody> parsed = loadBodies(contextClassLoader, classInternalName);
      cache.put(classInternalName, parsed);
      if (cache.size() > MAX_CACHED_CLASSES_PER_LOADER) {
        var oldest = cache.keySet().iterator();
        oldest.next();
        oldest.remove();
      }
      return parsed;
    }
  }

  private static Map<String, LambdaBody> loadBodies(ClassLoader loader, String classInternalName) {
    try (InputStream classFileStream = loader.getResourceAsStream(classInternalName + ".class")) {
      if (classFileStream == null) {
        throw new IllegalStateException("Bytecode not found for " + classInternalName);
      }
      return LambdaBodyReader.read(classFileStream.readAllBytes());
    } catch (IOException ioException) {
      throw new IllegalStateException("Cannot read class " + classInternalName, ioException);
    }
  }

  private static Object resolveValue(Value abstractValue, Object[] capturedValues) {
    if (abstractValue instanceof ConstantValue cv) {
      return cv.value();
    } else if (abstractValue instanceof CapturedValue cap) {
      return capturedValues[cap.index()];
    } else if (abstractValue instanceof RuntimeParamValue param) {
      return new RuntimeParameter(param.index());
    }
    return abstractValue == InvocationResult.INSTANCE ? UnknownValue.INSTANCE : abstractValue;
  }

  @Override
  public LambdaDescriptor analyze(Serializable lambda) {
    Objects.requireNonNull(lambda, "Lambda must not be null");
    JobInvocation invocation = JobPayloadFactory.toInvocation(lambda);
    return new LambdaDescriptor(
        invocation.targetClass(),
        invocation.methodName(),
        invocation.methodDescriptor(),
        invocation.staticMethod(),
        invocation.arguments().toArray(),
        invocation.runtimeArgIndexes());
  }

  private enum UnknownValue implements Value {
    INSTANCE
  }

  private enum InvocationResult implements Value {
    INSTANCE
  }

  private sealed interface Value {}

  record RuntimeParameter(int index) {}

  private record RuntimeParamValue(int index) implements Value {}

  record InvocationStep(
      String ownerInternalName,
      String methodName,
      String methodDescriptor,
      boolean isStatic,
      List<Object> arguments,
      Object receiver) {}

  record InspectionResult(List<InvocationStep> steps, boolean returnsOtherValue) {

    void requireInvocationResult() {
      if (returnsOtherValue) {
        throw new IllegalArgumentException(
            "The lambda returns a different value from the method call. Return the call's result"
                + " directly, or move the logic into one public method.");
      }
    }

    public InvocationStep last() {
      if (steps.isEmpty()) {
        throw new IllegalStateException("No invocation found in lambda");
      }
      return steps.get(steps.size() - 1);
    }
  }

  private record ConstantValue(Object value) implements Value {}

  private record CapturedValue(int index) implements Value {}

  // Identity is essential: NEW and its DUP aliases must refer to the same construction plan.
  private static final class NewInstanceMarker implements Value, Deferred {
    private final String desc;
    private final ClassLoader loader;
    private long order;
    private String constructorDescriptor;
    private List<Object> arguments;

    private NewInstanceMarker(String desc) {
      this.desc = desc;
      this.loader = analysisLoader();
    }

    @Override
    public long order() {
      return order;
    }
  }

  /**
   * Thrown when the analyzer encounters a JVM opcode it does not model. Callers that need to accept
   * arbitrary lambda bodies should catch this and fall back to opaque serialization rather than
   * trusting a partial analysis.
   */
  public static final class UnsupportedLambdaBytecodeException extends IllegalStateException {
    @Serial private static final long serialVersionUID = 1L;

    public UnsupportedLambdaBytecodeException(String message) {
      super(message);
    }
  }
}
