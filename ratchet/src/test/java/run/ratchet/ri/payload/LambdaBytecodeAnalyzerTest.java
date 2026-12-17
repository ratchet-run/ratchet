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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobContext;
import run.ratchet.api.SerializableBiConsumer;
import run.ratchet.api.SerializableCheckedRunnable;
import run.ratchet.api.SerializableConsumer;
import run.ratchet.ri.payload.LambdaBody.ClassLiteral;
import run.ratchet.ri.payload.LambdaBody.Constant;
import run.ratchet.ri.payload.LambdaBody.Invoke;
import run.ratchet.ri.payload.LambdaBody.InvokeKind;
import run.ratchet.ri.payload.LambdaBody.Op;
import run.ratchet.ri.payload.LambdaBody.Unsupported;
import run.ratchet.ri.payload.LambdaBytecodeAnalyzer.RuntimeParameter;
import run.ratchet.ri.payload.LambdaBytecodeAnalyzer.UnsupportedLambdaBytecodeException;

class LambdaBytecodeAnalyzerTest {
  public record Order(String id, int quantity) {}

  public record Envelope(Order order) {}

  public static final class Pojo {
    private final String label;

    public Pojo(String label) {
      this.label = label;
    }

    public String getLabel() {
      return label;
    }
  }

  public enum Mode {
    FAST
  }

  public static final String STATIC_REFERENCE = new String("static");
  private final String field = new String("field");

  public static void order(Order value) {}

  public static void envelope(Envelope value) {}

  public static void pojo(Pojo value) {}

  public static void text(String value) {}

  public static void mode(Mode value) {}

  @Test
  void inlineRecordAndCapturedConstructorArgumentsAreResolved() {
    String id = "o-1";
    SerializableCheckedRunnable task = () -> order(new Order(id, 3));
    assertEquals(List.of(new Order(id, 3)), JobPayloadFactory.fromLambda(task).args());
    assertEquals(new Order(id, 3), new LambdaBytecodeAnalyzer().analyze(task).capturedArgs()[0]);
  }

  @Test
  void inlinePojoAndNestedConstructionAreResolved() {
    assertEquals(
        "label",
        ((Pojo)
                JobPayloadFactory.fromLambda(
                        (SerializableCheckedRunnable) () -> pojo(new Pojo("label")))
                    .args()
                    .get(0))
            .getLabel());
    assertEquals(
        List.of(new Envelope(new Order("nested", 2))),
        JobPayloadFactory.fromLambda(
                (SerializableCheckedRunnable) () -> envelope(new Envelope(new Order("nested", 2))))
            .args());
  }

  @Test
  void enumConstantUsesItsPersistedName() {
    assertEquals(
        List.of("FAST"),
        JobPayloadFactory.fromLambda((SerializableCheckedRunnable) () -> mode(Mode.FAST)).args());
  }

  @Test
  void staticReferenceAndInstanceFieldFailInsteadOfBecomingNull() {
    assertUnresolved((SerializableCheckedRunnable) () -> text(STATIC_REFERENCE));
    assertUnresolved((SerializableCheckedRunnable) () -> text(field));
  }

  @Test
  void unresolvedNestedAdapterSlotCannotBeReplacedByWrapperArgument() {
    SerializableConsumer<String> target = ignored -> text(field);
    SerializableCheckedRunnable wrapper = () -> target.accept("replacement");
    assertUnresolved(wrapper);
  }

  @Test
  void literalNullRemainsNullIncludingInsideAnAdapter() {
    SerializableConsumer<String> target = ignored -> text(null);
    assertEquals(
        Arrays.asList((Object) null),
        JobPayloadFactory.fromLambda(
                (SerializableCheckedRunnable) () -> target.accept("replacement"))
            .args());
  }

  @Test
  void callResultKeepsTheSingleInvocationDiagnostic() {
    String label = " label ";
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                JobPayloadFactory.fromLambda(
                    (SerializableCheckedRunnable) () -> text(label.trim())));
    assertTrue(error.getMessage().contains("requires exactly one method invocation"));
    assertTrue(error.getMessage().contains("Found 2 invocations"));
  }

  private static void assertUnresolved(Serializable task) {
    IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> JobPayloadFactory.fromLambda(task));
    assertTrue(error.getMessage().contains("argument 1"));
    assertTrue(error.getMessage().contains("java.lang.String"));
    assertTrue(error.getMessage().contains(".text"));
    assertTrue(error.getMessage().contains("local variable"));
    assertThrows(IllegalArgumentException.class, () -> new LambdaBytecodeAnalyzer().analyze(task));
  }

  public static final class ThrowingArgument {
    public ThrowingArgument() {
      throw new IllegalStateException("constructor failure");
    }
  }

  public static final class CountedArgument {
    static int constructions;

    final int sequence = ++constructions;
    final CountedArgument child;

    public CountedArgument() {
      this(null);
    }

    public CountedArgument(CountedArgument child) {
      this.child = child;
    }
  }

  public static void throwing(ThrowingArgument value) {}

  public static void counted(CountedArgument value) {}

  private static void hidden(CountedArgument value) {}

  @Test
  void constructorFailureNamesTheTypeAndPreservesTheCause() {
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                JobPayloadFactory.fromLambda(
                    (SerializableCheckedRunnable) () -> throwing(new ThrowingArgument())));
    assertTrue(error.getMessage().contains(ThrowingArgument.class.getName()));
    assertEquals("constructor failure", error.getCause().getMessage());
  }

  @Test
  void cheapRejectionsDoNotRunConstructors() {
    CountedArgument.constructions = 0;
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobPayloadFactory.fromLambda(
                (SerializableCheckedRunnable) () -> hidden(new CountedArgument())));
    assertEquals(0, CountedArgument.constructions);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobPayloadFactory.fromLambda(
                (SerializableCheckedRunnable)
                    () -> {
                      counted(new CountedArgument());
                      text("second");
                    }));
    assertEquals(0, CountedArgument.constructions);
  }

  @Test
  void capturedArgumentWithAnUnknownFieldReceiverStillWorks() {
    String context = "captured";
    assertEquals(
        List.of(context),
        JobPayloadFactory.fromLambda(
                (SerializableCheckedRunnable) () -> instanceTarget.label(context))
            .args());
  }

  private static boolean staticOwnerInitialized;
  private static boolean enumInitialized;

  public static final class UninitializedStatics {
    public static final String VALUE;

    static {
      staticOwnerInitialized = true;
      VALUE = "value";
    }
  }

  public enum UninitializedMode {
    FAST;

    static {
      enumInitialized = true;
    }
  }

  public static void lazyMode(UninitializedMode mode) {}

  @Test
  void metadataInspectionDoesNotInitializeStaticOwnersOrEnums() {
    assertUnresolved((SerializableCheckedRunnable) () -> text(UninitializedStatics.VALUE));
    assertEquals(false, staticOwnerInitialized);
    assertEquals(
        List.of("FAST"),
        JobPayloadFactory.fromLambda(
                (SerializableCheckedRunnable) () -> lazyMode(UninitializedMode.FAST))
            .args());
    assertEquals(false, enumInitialized);
  }

  @Test
  void runtimeArgumentsAndNullConstructorArgumentsRemainDistinct() {
    assertEquals(
        List.of(new Order(null, 3)),
        JobPayloadFactory.fromLambda((SerializableCheckedRunnable) () -> order(new Order(null, 3)))
            .args());
    SerializableConsumer<Order> callback = value -> order(value);
    assertEquals(Arrays.asList((Object) null), JobPayloadFactory.fromLambda(callback).args());
    assertEquals(List.of(0), JobPayloadFactory.fromLambda(callback).runtimeArgIndexes());
  }

  public record Pair(Order first, Order second) {}

  public record PrimitiveArgument(long number, double fraction, boolean enabled, char code) {}

  public static void pair(Pair value) {}

  public static void primitiveArgument(PrimitiveArgument value) {}

  @Test
  void distinctAllocationsKeepTheirIdentityAndWideConstructorArgumentsKeepTheirSlots() {
    assertEquals(
        List.of(new Pair(new Order("first", 1), new Order("second", 2))),
        JobPayloadFactory.fromLambda(
                (SerializableCheckedRunnable)
                    () -> pair(new Pair(new Order("first", 1), new Order("second", 2))))
            .args());
    assertEquals(
        List.of(new PrimitiveArgument(42L, 0.5, true, 'a')),
        JobPayloadFactory.fromLambda(
                (SerializableCheckedRunnable)
                    () -> primitiveArgument(new PrimitiveArgument(42L, 0.5, true, 'a')))
            .args());
  }

  public record EnumArgument(Mode mode) {}

  public static void enumArgument(EnumArgument value) {}

  @Test
  void enumConstructorArgumentsAreResolvedWhenTheObjectIsConstructed() {
    assertEquals(
        List.of(new EnumArgument(Mode.FAST)),
        JobPayloadFactory.fromLambda(
                (SerializableCheckedRunnable) () -> enumArgument(new EnumArgument(Mode.FAST)))
            .args());
  }

  public static void twoCounted(CountedArgument first, CountedArgument second) {}

  @Test
  void swappedArgumentsAreConstructedInCodeOrder() {
    CountedArgument.constructions = 0;
    SerializableCheckedRunnable task =
        () -> {
          var first = new CountedArgument();
          var second = new CountedArgument();
          twoCounted(second, first);
        };
    var args = JobPayloadFactory.fromLambda(task).args();
    assertEquals(2, ((CountedArgument) args.get(0)).sequence);
    assertEquals(1, ((CountedArgument) args.get(1)).sequence);
  }

  @Test
  void nestedConstructionFollowsTheSiblingAndPrecedesItsParent() {
    CountedArgument.constructions = 0;
    SerializableCheckedRunnable task =
        () -> {
          var sibling = new CountedArgument();
          twoCounted(new CountedArgument(new CountedArgument()), sibling);
        };
    var args = JobPayloadFactory.fromLambda(task).args();
    var parent = (CountedArgument) args.get(0);
    assertEquals(1, ((CountedArgument) args.get(1)).sequence);
    assertEquals(2, parent.child.sequence);
    assertEquals(3, parent.sequence);
  }

  @Test
  void wrapperArgumentsAreConstructedBeforeAdapterArguments() {
    CountedArgument.constructions = 0;
    SerializableConsumer<CountedArgument> adapter =
        first -> twoCounted(new CountedArgument(), first);
    SerializableCheckedRunnable wrapper = () -> adapter.accept(new CountedArgument());
    var args = JobPayloadFactory.fromLambda(wrapper).args();
    assertEquals(2, ((CountedArgument) args.get(0)).sequence);
    assertEquals(1, ((CountedArgument) args.get(1)).sequence);
  }

  public enum InitializingMode {
    READY;

    static {
      ModeObserver.initialized = true;
    }
  }

  public static final class ModeObserver {
    static boolean initialized;

    final boolean sawMode = initialized;
  }

  public record ModeParent(InitializingMode mode, ModeObserver observer) {}

  public static void acceptModeParent(ModeParent parent) {}

  @Test
  void enumArgumentIsInitializedBeforeALaterSiblingIsConstructed() {
    SerializableCheckedRunnable task =
        () -> acceptModeParent(new ModeParent(InitializingMode.READY, new ModeObserver()));
    var parent = (ModeParent) JobPayloadFactory.fromLambda(task).args().get(0);
    assertSame(InitializingMode.READY, parent.mode());
    assertTrue(parent.observer().sawMode);
  }

  @Test
  void localAliasesOfAConstructedObjectAreEvaluatedOnlyOnce() {
    CountedArgument.constructions = 0;
    var payload =
        JobPayloadFactory.fromLambda(
            (SerializableCheckedRunnable)
                () -> {
                  CountedArgument value = new CountedArgument();
                  twoCounted(value, value);
                });
    assertSame(payload.args().get(0), payload.args().get(1));
    assertEquals(1, CountedArgument.constructions);
  }

  public static void wideString(long a, double b, String value) {}

  @Test
  void wideCapturesBeforeOneParameterKeepIndexZero() {
    long a = Long.parseLong("42");
    double b = Double.parseDouble("0.5");
    SerializableConsumer<String> callback = value -> wideString(a, b, value);
    var invocation = JobPayloadFactory.toInvocation(callback);
    assertEquals(Arrays.asList(a, b, null), invocation.arguments());
    assertEquals(Arrays.asList(null, null, 0), invocation.runtimeArgIndexes());
  }

  private final Target instanceTarget = new Target();

  @Test
  void nonStaticSyntheticLambdaSkipsTheCapturedThisSlot() {
    SerializableConsumer<JobContext> callback = ctx -> instanceTarget.success(ctx);
    var step =
        LambdaBytecodeAnalyzer.inspect(
                LambdaSerialization.toSerializedLambda(callback, "Expected lambda"))
            .last();
    assertEquals(List.of(new RuntimeParameter(0)), step.arguments());
  }

  @Test
  void inlineParametersAndReceiversRemainDistinctFromUnknownValues() {
    SerializableBiConsumer<JobContext, Throwable> callback =
        (ctx, error) -> Target.record(ctx, error);
    var step =
        LambdaBytecodeAnalyzer.inspect(
                LambdaSerialization.toSerializedLambda(callback, "Expected lambda"))
            .last();
    assertEquals(List.of(new RuntimeParameter(0), new RuntimeParameter(1)), step.arguments());
    assertEquals(
        Arrays.asList(null, null),
        Arrays.asList(new LambdaBytecodeAnalyzer().analyze(callback).capturedArgs()));

    assertEquals(List.of(0, 1), new LambdaBytecodeAnalyzer().analyze(callback).runtimeArgIndexes());

    SerializableConsumer<JobContext> receiver = ctx -> ctx.jobId();
    var receiverStep =
        LambdaBytecodeAnalyzer.inspect(
                LambdaSerialization.toSerializedLambda(receiver, "Expected lambda"))
            .last();
    assertEquals(new RuntimeParameter(0), receiverStep.receiver());
  }

  @Test
  void wideCapturesAndFunctionalParametersUseTheirActualLocalSlots() {
    long capturedLong = Long.parseLong("42");
    double capturedDouble = Double.parseDouble("0.5");
    WideCallback callback =
        (number, fraction, ctx) -> Target.wide(capturedLong, capturedDouble, number, fraction, ctx);
    var step =
        LambdaBytecodeAnalyzer.inspect(
                LambdaSerialization.toSerializedLambda(callback, "Expected lambda"))
            .last();
    assertEquals(
        List.of(
            capturedLong,
            capturedDouble,
            new RuntimeParameter(0),
            new RuntimeParameter(1),
            new RuntimeParameter(2)),
        step.arguments());
  }

  @Test
  void unboundMethodReferenceKeepsItsImplicitReceiverAndShiftsTargetParameters() {
    UnboundCallback callback = Target::instance;
    var step =
        LambdaBytecodeAnalyzer.inspect(
                LambdaSerialization.toSerializedLambda(callback, "Expected lambda"))
            .last();
    assertEquals(new RuntimeParameter(0), step.receiver());
    assertEquals(List.of(new RuntimeParameter(1)), step.arguments());
    UnboundPredicate predicate = Target::isOk;
    var predicateStep =
        LambdaBytecodeAnalyzer.inspect(
                LambdaSerialization.toSerializedLambda(predicate, "Expected lambda"))
            .last();
    assertEquals(new RuntimeParameter(0), predicateStep.receiver());
    assertEquals(List.of(), predicateStep.arguments());
  }

  @FunctionalInterface
  interface WideCallback extends Serializable {
    void accept(long number, double fraction, JobContext ctx);
  }

  @FunctionalInterface
  interface UnboundCallback extends Serializable {
    void accept(Target target, JobContext ctx);
  }

  @FunctionalInterface
  interface UnboundPredicate extends Serializable {
    boolean test(Target target);
  }

  public static final class Target {
    public static void record(JobContext ctx, Throwable error) {}

    public static void wide(
        long capturedLong, double capturedDouble, long number, double fraction, JobContext ctx) {}

    public void instance(JobContext ctx) {}

    public void success(JobContext ctx) {}

    public void label(String value) {}

    public boolean isOk() {
      return true;
    }
  }

  @Test
  void operandStackUnderflowReportsMalformedBytecodeBeforeLaterUnsupportedOpcode() {
    var body = new LambdaBody(true, List.of(Op.ADD, new Unsupported(97)));
    var failure =
        assertThrows(
            UnsupportedLambdaBytecodeException.class,
            () -> LambdaBytecodeAnalyzer.simulate(body, "()V", new Object[0]));
    assertEquals(
        "Malformed lambda bytecode: operand stack underflow while reading integer operand",
        failure.getMessage());
  }

  @Test
  void divideByZeroLeavesAnUnresolvedArgument() {
    var body =
        new LambdaBody(
            true,
            List.of(
                new Constant(4),
                new Constant(0),
                Op.DIVIDE,
                new Invoke("Target", "accept", "(I)V", InvokeKind.STATIC),
                Op.RETURN));
    var step = LambdaBytecodeAnalyzer.simulate(body, "()V", new Object[0]).last();
    var failure =
        assertThrows(
            IllegalArgumentException.class, () -> LambdaBytecodeAnalyzer.requireResolved(step));
    assertTrue(
        failure.getMessage().contains("argument 1 (int) of Target.accept cannot be determined"));
  }

  @Test
  void unresolvedParameterNamesKeepPackagesArrayDimensionsAndNestedClassNames() {
    for (Class<?> type : List.of(String[].class, Order.class)) {
      var body =
          new LambdaBody(
              true,
              List.of(
                  Op.UNKNOWN,
                  new Invoke(
                      "Target", "accept", "(" + type.descriptorString() + ")V", InvokeKind.STATIC),
                  Op.RETURN));
      var step = LambdaBytecodeAnalyzer.simulate(body, "()V", new Object[0]).last();
      var failure =
          assertThrows(
              IllegalArgumentException.class, () -> LambdaBytecodeAnalyzer.requireResolved(step));
      assertTrue(failure.getMessage().contains("argument 1 (" + type.getTypeName() + ")"));
    }
  }

  public record Holder(Class<?> type) {}

  public static void holder(Holder value) {}

  public static void acceptType(Class<?> type) {}

  @Test
  void classLiteralResolvesLikeACapturedClass() {
    Class<?> type = String.class;
    SerializableCheckedRunnable captured = () -> acceptType(type);
    SerializableCheckedRunnable literal = () -> acceptType(String.class);
    assertSame(type, JobPayloadFactory.fromLambda(captured).args().get(0));
    assertSame(type, JobPayloadFactory.fromLambda(literal).args().get(0));
  }

  @Test
  void constructorReceivesClassLiteral() {
    SerializableCheckedRunnable task = () -> holder(new Holder(String.class));
    assertEquals(List.of(new Holder(String.class)), JobPayloadFactory.fromLambda(task).args());
  }

  @Test
  void arrayAndNestedClassLiteralsResolveWithoutInitialization() {
    SerializableCheckedRunnable array = () -> acceptType(int[].class);
    SerializableCheckedRunnable nested = () -> acceptType(UninitializedStatics.class);
    assertSame(int[].class, JobPayloadFactory.fromLambda(array).args().get(0));
    assertSame(UninitializedStatics.class, JobPayloadFactory.fromLambda(nested).args().get(0));
    assertFalse(staticOwnerInitialized);
  }

  @Test
  void primitiveTypeFieldAndUnavailableClassLiteralRemainUnknown() {
    SerializableCheckedRunnable primitive = () -> acceptType(int.class);
    var fieldFailure =
        assertThrows(IllegalArgumentException.class, () -> JobPayloadFactory.fromLambda(primitive));
    assertTrue(
        fieldFailure.getMessage().contains("cannot be determined when the job is submitted"));

    var body =
        new LambdaBody(
            true,
            List.of(
                new ClassLiteral("Lmissing/Application;"),
                new Invoke("Target", "accept", "(Ljava/lang/Class;)V", InvokeKind.STATIC),
                Op.RETURN));
    var step = LambdaBytecodeAnalyzer.simulate(body, "()V", new Object[0]).last();
    var failure =
        assertThrows(
            IllegalArgumentException.class, () -> LambdaBytecodeAnalyzer.requireResolved(step));
    assertTrue(
        failure
            .getMessage()
            .contains(
                "(java.lang.Class) of Target.accept cannot be determined when the job is"
                    + " submitted"));
  }
}
