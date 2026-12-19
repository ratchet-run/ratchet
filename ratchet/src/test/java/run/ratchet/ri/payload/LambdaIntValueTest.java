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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.json.bind.Jsonb;
import jakarta.json.bind.JsonbBuilder;
import java.io.Serializable;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import run.ratchet.api.SerializableCheckedRunnable;
import run.ratchet.api.SerializableConsumer;
import run.ratchet.api.SerializablePredicate;
import run.ratchet.ri.payload.LambdaBody.Constant;
import run.ratchet.ri.payload.LambdaBody.Instruction;
import run.ratchet.ri.payload.LambdaBody.Invoke;
import run.ratchet.ri.payload.LambdaBody.InvokeKind;
import run.ratchet.ri.payload.LambdaBody.NewObject;
import run.ratchet.ri.payload.LambdaBody.Op;
import run.ratchet.ri.payload.LambdaBytecodeAnalyzer.UnsupportedLambdaBytecodeException;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.store.entity.JobPayload;

/**
 * Bytecode keeps boolean, char, byte and short values as ints. A job must still receive the value
 * and the type that a direct call would pass.
 */
class LambdaIntValueTest {
  public interface Flag extends Serializable {
    void accept(boolean value);
  }

  public interface Letter extends Serializable {
    void accept(char value);
  }

  public interface Count extends Serializable {
    void accept(int value);
  }

  public record Line(String id, int quantity) {}

  public record Small(byte value) {}

  public record Switch(boolean value) {}

  public record Mixed(boolean flag, char letter, byte small, short medium, int number) {}

  static int field = 5;

  public static void ping() {}

  public static void run(int value) {}

  public static void flag(boolean value) {}

  public static void letter(char value) {}

  public static void small(byte value) {}

  public static void medium(short value) {}

  public static void boxed(Integer value) {}

  public static void any(Object value) {}

  public static <T> void generic(T value) {}

  public static void line(Line value) {}

  public static void mixed(Mixed value) {}

  public static boolean matches(String value, boolean expected) {
    return expected;
  }

  private static List<Object> received;

  public static void receive(boolean flag, char letter, byte small, short medium, int number) {
    received = List.of(flag, letter, small, medium, number);
  }

  @Test
  void booleanLiteralKeepsItsType() {
    assertArgument(true, () -> flag(true));
    assertArgument(false, () -> flag(false));
  }

  @Test
  void charLiteralKeepsItsType() {
    assertArgument('x', () -> letter('x'));
    assertArgument('\0', () -> letter('\0'));
    assertArgument('\uffff', () -> letter('\uffff'));
  }

  @Test
  void byteAndShortLiteralsKeepTheirType() {
    assertArgument(Byte.MIN_VALUE, () -> small(Byte.MIN_VALUE));
    assertArgument(Byte.MAX_VALUE, () -> small(Byte.MAX_VALUE));
    assertArgument(Short.MIN_VALUE, () -> medium(Short.MIN_VALUE));
    assertArgument(Short.MAX_VALUE, () -> medium(Short.MAX_VALUE));
  }

  @Test
  void literalPassedThroughAnAdapterKeepsItsType() {
    Flag target = value -> flag(value);
    assertArgument(true, () -> target.accept(true));
    Letter reference = LambdaIntValueTest::any;
    assertArgument('x', () -> reference.accept('x'));
  }

  @Test
  void charPassedThroughAnAdapterWidensToAnIntParameter() {
    char letter = 'x';
    Letter lambda = value -> run(value);
    assertArgument((int) 'x', () -> lambda.accept('x'));
    assertArgument((int) 'x', () -> lambda.accept(letter));
    Letter reference = LambdaIntValueTest::run;
    assertArgument((int) 'x', () -> reference.accept('x'));
    assertArgument((int) 'x', () -> reference.accept(letter));
  }

  @Test
  void batchItemWidensToAnIntParameter() {
    SerializableConsumer<Character> action = LambdaIntValueTest::run;
    assertEquals(List.of((int) 'x'), JobPayloadFactory.fromLambda(action, List.of('x')).args());
  }

  @Test
  void workflowConditionLiteralKeepsItsType() {
    SerializablePredicate<String> condition = value -> matches(value, true);
    assertEquals(
        Arrays.asList(null, true), JobPayloadFactory.fromConditionLambda(condition).args());
  }

  @Test
  void publicAnalyzerReportsTheParameterType() {
    SerializableCheckedRunnable task = () -> flag(true);
    assertEquals(true, new LambdaBytecodeAnalyzer().analyze(task).capturedArgs()[0]);
  }

  @Test
  void constructorLiteralsKeepTheirType() {
    assertArgument(
        new Mixed(true, 'x', (byte) -1, (short) 300, 5),
        () -> mixed(new Mixed(true, 'x', (byte) -1, (short) 300, 5)));
  }

  @Test
  void capturedCharByteAndShortWidenToAnIntParameter() {
    char letter = 'x';
    byte small = -1;
    short medium = 300;
    assertArgument((int) 'x', () -> run(letter));
    assertArgument(-1, () -> run(small));
    assertArgument(300, () -> run(medium));
  }

  @Test
  void referenceParametersReceiveTheCapturedValueUnchanged() {
    Integer number = 1;
    Character letter = 'x';
    assertArgument(1, () -> boxed(number));
    assertArgument(1, () -> any(number));
    assertArgument(1, () -> generic(number));
    assertArgument('x', () -> any(letter));
    assertArgument('x', () -> generic(letter));
  }

  @Test
  void intArithmeticOnCapturedValuesIsComputedAtSubmission() {
    int n = 5;
    int m = 3;
    assertArgument(6, () -> run(n + 1));
    assertArgument(-4, () -> run(1 - n));
    assertArgument(15, () -> run(n * m));
    assertArgument(1, () -> run(n / m));
    assertArgument(2, () -> run(n % m));
    assertArgument(26, () -> run(n * n + 1));
  }

  @Test
  void intArithmeticWrapsAsInJava() {
    int max = Integer.MAX_VALUE;
    int min = Integer.MIN_VALUE;
    int minusOne = -1;
    assertArgument(Integer.MIN_VALUE, () -> run(max + 1));
    assertArgument(Integer.MAX_VALUE, () -> run(min - 1));
    assertArgument(-2, () -> run(max * 2));
    assertArgument(Integer.MIN_VALUE, () -> run(min / minusOne));
  }

  @Test
  void charByteAndShortOperandsWidenToInt() {
    char letter = 'x';
    byte small = Byte.MAX_VALUE;
    short medium = Short.MAX_VALUE;
    assertArgument('x' + 1, () -> run(letter + 1));
    assertArgument(128, () -> run(small + 1));
    assertArgument(32_768, () -> run(medium + 1));
    assertArgument('x' + 127, () -> run(letter + small));
  }

  @Test
  void intArithmeticInsideAConstructorIsComputedAtSubmission() {
    int n = 5;
    assertArgument(new Line("a", 6), () -> line(new Line("a", n + 1)));
  }

  @Test
  void divisionAndRemainderByZeroAreRefused() {
    int n = 5;
    int zero = 0;
    assertDivisionRefused(() -> run(n / zero));
    assertDivisionRefused(() -> run(n % zero));
    assertDivisionRefused(() -> line(new Line("a", n / zero)));
  }

  /** The job would fail in Java, so it must not be stored without the failing part. */
  @Test
  void divisionByZeroIsRefusedWhenItsResultIsNotUsed() {
    int n = 5;
    int zero = 0;
    Count adapter = ignored -> ping();
    assertDivisionRefused(() -> adapter.accept(n / zero));
    assertDivisionRefused(
        () -> {
          int unused = n / zero;
          ping();
        });
    // Ratchet cannot read the field, but no value of it makes the division work.
    assertDivisionRefused(
        () -> {
          int unused = field / zero;
          ping();
        });
    assertDivisionRefused(
        () -> {
          int unused = field % 0;
          ping();
        });
  }

  @Test
  void unsupportedOperationsAreRefusedWithAdvice() {
    int n = 5;
    char letter = 'x';
    assertOperationRefused(() -> run(n << 1));
    assertOperationRefused(() -> letter((char) (letter + 1)));
  }

  /** The compiler narrows first, so only hand-made or generated bytecode can hold these values. */
  @Test
  void outOfRangeIntsAreRefusedInsteadOfTruncated() {
    for (int value : new int[] {Byte.MIN_VALUE - 1, Byte.MAX_VALUE + 1}) {
      assertIntRefused(value, "B");
    }
    for (int value : new int[] {Short.MIN_VALUE - 1, Short.MAX_VALUE + 1}) {
      assertIntRefused(value, "S");
    }
    for (int value : new int[] {-1, Character.MAX_VALUE + 1}) {
      assertIntRefused(value, "C");
    }
    for (int value : new int[] {-1, 2}) {
      assertIntRefused(value, "Z");
    }
  }

  @Test
  void outOfRangeConstructorArgumentsAreRefusedInsteadOfTruncated() {
    assertConstructionRefused(300, "B", Small.class);
    assertConstructionRefused(2, "Z", Switch.class);
  }

  @Test
  void literalsReachTheMethodAfterStorage() throws Exception {
    JobPayload payload =
        submitted(() -> receive(true, 'x', (byte) -1, (short) 300, Integer.MIN_VALUE));
    JobPayload stored;
    try (Jsonb jsonb = JsonbBuilder.create()) {
      stored = jsonb.fromJson(jsonb.toJson(payload), JobPayload.class);
    }
    var method =
        LambdaIntValueTest.class.getMethod(
            "receive", boolean.class, char.class, byte.class, short.class, int.class);
    received = null;
    method.invoke(
        null,
        ArgumentMaterializer.materialize(
                stored,
                method.getGenericParameterTypes(),
                new JsonbTestPayloadSerializer(),
                name -> false)
            .args()
            .toArray());
    assertEquals(List.of(true, 'x', (byte) -1, (short) 300, Integer.MIN_VALUE), received);
  }

  private static void assertIntRefused(int value, String type) {
    assertBodyRefused(
        List.of(
            new Constant(value),
            new Invoke("Jobs", "accept", "(" + type + ")V", InvokeKind.STATIC),
            Op.RETURN));
  }

  private static void assertConstructionRefused(int value, String type, Class<?> argument) {
    String name = argument.getName().replace('.', '/');
    assertBodyRefused(
        List.of(
            new NewObject(name),
            Op.DUP,
            new Constant(value),
            new Invoke(name, "<init>", "(" + type + ")V", InvokeKind.CONSTRUCTOR),
            new Invoke("Jobs", "accept", "(L" + name + ";)V", InvokeKind.STATIC),
            Op.RETURN));
  }

  private static void assertBodyRefused(List<Instruction> instructions) {
    var body = new LambdaBody(true, instructions);
    var step = LambdaBytecodeAnalyzer.simulate(body, "()V", new Object[0]).last();
    var error =
        assertThrows(
            IllegalArgumentException.class,
            () -> LambdaBytecodeAnalyzer.requireResolved(step),
            instructions::toString);
    assertTrue(error.getMessage().contains("Compute the value before the lambda"), error::toString);
  }

  private static void assertArgument(Object expected, SerializableCheckedRunnable task) {
    assertEquals(List.of(expected), submitted(task).args());
  }

  private static void assertDivisionRefused(SerializableCheckedRunnable task) {
    var error = assertThrows(IllegalArgumentException.class, () -> submitted(task));
    assertTrue(error.getMessage().contains("The lambda divides by zero"), error::toString);
  }

  private static void assertOperationRefused(SerializableCheckedRunnable task) {
    var error = assertThrows(UnsupportedLambdaBytecodeException.class, () -> submitted(task));
    assertTrue(error.getMessage().contains("Compute the value before the lambda"), error::toString);
  }

  /** The path submit() takes: resolve, build deferred arguments, validate. */
  private static JobPayload submitted(SerializableCheckedRunnable task) {
    JobPayload payload =
        JobPayloadFactory.evaluateArguments(
            JobPayloadFactory.fromInvocation(new DefaultJobInvocationResolver().resolve(task)));
    new JobPayloadInputValidator().validateAtCreation(payload);
    return payload;
  }
}
