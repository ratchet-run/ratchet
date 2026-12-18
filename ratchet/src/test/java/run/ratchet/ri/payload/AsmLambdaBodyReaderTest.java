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

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import run.ratchet.api.SerializableCheckedRunnable;
import run.ratchet.ri.payload.LambdaBody.ClassLiteral;
import run.ratchet.ri.payload.LambdaBody.Constant;
import run.ratchet.ri.payload.LambdaBody.Invoke;
import run.ratchet.ri.payload.LambdaBody.InvokeKind;
import run.ratchet.ri.payload.LambdaBody.Load;
import run.ratchet.ri.payload.LambdaBody.NewObject;
import run.ratchet.ri.payload.LambdaBody.Op;
import run.ratchet.ri.payload.LambdaBody.ReadField;
import run.ratchet.ri.payload.LambdaBody.Store;
import run.ratchet.ri.payload.LambdaBody.Unsupported;
import run.ratchet.ri.payload.LambdaBytecodeAnalyzer.UnsupportedLambdaBytecodeException;

class AsmLambdaBodyReaderTest {
  private static final String OWNER = "run/ratchet/ri/payload/AsmLambdaBodyReaderTest";
  private final Runnable action = () -> {};

  private static void constants(
      String text,
      Object value,
      int small,
      int medium,
      int large,
      int huge,
      long count,
      float factor,
      double ratio,
      Class<?> type) {}

  private static void numbers(long count, double ratio, int result) {}

  private static String key(SerializableCheckedRunnable task) {
    var lambda = LambdaSerialization.toSerializedLambda(task, "Expected lambda");
    return lambda.getImplMethodName() + lambda.getImplMethodSignature();
  }

  @Test
  void decodesCompiledLambdas() throws IOException {
    Map<String, LambdaBody> bodies;
    try (var stream =
        AsmLambdaBodyReaderTest.class.getResourceAsStream("AsmLambdaBodyReaderTest.class")) {
      bodies = AsmLambdaBodyReader.read(stream.readAllBytes());
    }
    assertTrue(bodies.keySet().stream().allMatch(name -> name.startsWith("lambda$")));
    assertEquals(
        new LambdaBody(
            true,
            List.of(
                new Constant("text"),
                new Constant(null),
                new Constant(3),
                new Constant(100),
                new Constant(1000),
                new Constant(100000),
                new Constant(1L),
                new Constant(2f),
                new Constant(1d),
                new ClassLiteral("[I"),
                new Invoke(
                    OWNER,
                    "constants",
                    "(Ljava/lang/String;Ljava/lang/Object;IIIIJFDLjava/lang/Class;)V",
                    InvokeKind.STATIC),
                Op.RETURN)),
        bodies.get(
            key(() -> constants("text", null, 3, 100, 1000, 100000, 1L, 2f, 1d, int[].class))));

    assertEquals(
        new LambdaBody(
            true,
            List.of(
                new Constant(42L),
                new Store(0),
                new Constant(3.5d),
                new Store(2),
                new Constant(5),
                new Store(4),
                new Load(0),
                new Load(2),
                new Load(4),
                new Constant(2),
                Op.ADD,
                new Constant(3),
                Op.SUBTRACT,
                new Constant(4),
                Op.MULTIPLY,
                new Constant(5),
                Op.DIVIDE,
                new Constant(6),
                Op.REMAINDER,
                new Invoke(OWNER, "numbers", "(JDI)V", InvokeKind.STATIC),
                Op.RETURN)),
        bodies.get(
            key(
                () -> {
                  long count = 42L;
                  double ratio = 3.5d;
                  int value = 5;
                  numbers(count, ratio, (value + 2 - 3) * 4 / 5 % 6);
                })));

    assertEquals(
        new LambdaBody(
            false,
            List.of(
                new Load(0),
                new ReadField(OWNER, "action", false),
                new Invoke("java/lang/Runnable", "run", "()V", InvokeKind.INSTANCE),
                new NewObject("java/lang/StringBuilder"),
                Op.DUP,
                new Invoke("java/lang/StringBuilder", "<init>", "()V", InvokeKind.CONSTRUCTOR),
                new ReadField("java/lang/Integer", "TYPE", true),
                new Invoke(
                    "java/lang/StringBuilder",
                    "append",
                    "(Ljava/lang/Object;)Ljava/lang/StringBuilder;",
                    InvokeKind.INSTANCE),
                Op.POP,
                Op.RETURN)),
        bodies.get(
            key(
                () -> {
                  action.run();
                  new StringBuilder().append(Integer.TYPE);
                })));

    var body =
        bodies.get(
            key(
                () -> {
                  int value = 2;
                  numbers(0L, 0d, -value);
                }));
    assertEquals(
        new LambdaBody(
            true,
            List.of(
                new Constant(2),
                new Store(0),
                new Constant(0L),
                new Constant(0d),
                new Load(0),
                new Unsupported(Opcodes.INEG),
                new Invoke(OWNER, "numbers", "(JDI)V", InvokeKind.STATIC),
                Op.RETURN)),
        body);
    var failure =
        assertThrows(
            UnsupportedLambdaBytecodeException.class,
            () -> LambdaBytecodeAnalyzer.simulate(body, "()V", new Object[0]));
    assertTrue(
        failure.getMessage().startsWith("Lambda analysis does not support opcode 116 (0x74)"));
  }

  @Test
  void normalizesEquivalentEncodingsAndUnknownConstants() {
    var writer = new ClassWriter(0);
    writer.visit(Opcodes.V17, Opcodes.ACC_PUBLIC, "Sample", null, "java/lang/Object", null);
    var method =
        writer.visitMethod(
            Opcodes.ACC_STATIC, "lambda$sample", "(Ljava/lang/Object;)V", null, null);
    method.visitCode();
    method.visitVarInsn(Opcodes.ALOAD, 0);
    method.visitInsn(Opcodes.POP);
    // Force the two-byte ALOAD form that visitVarInsn shortens to ALOAD_0.
    method.visitIntInsn(Opcodes.ALOAD, 0);
    method.visitInsn(Opcodes.POP);
    method.visitInsn(Opcodes.ICONST_3);
    method.visitInsn(Opcodes.POP);
    method.visitIntInsn(Opcodes.BIPUSH, 3);
    method.visitInsn(Opcodes.POP);
    method.visitIntInsn(Opcodes.SIPUSH, 3);
    method.visitInsn(Opcodes.POP);
    method.visitLdcInsn(3);
    method.visitInsn(Opcodes.POP);
    method.visitLdcInsn(Type.getMethodType("()V"));
    method.visitInsn(Opcodes.POP);
    method.visitLdcInsn(
        new Handle(Opcodes.H_INVOKEVIRTUAL, "java/lang/String", "length", "()I", false));
    method.visitInsn(Opcodes.POP);
    method.visitInsn(Opcodes.RETURN);
    method.visitMaxs(1, 1);
    method.visitEnd();
    writer.visitEnd();

    var expected =
        new LambdaBody(
            true,
            List.of(
                new Load(0),
                Op.POP,
                new Load(0),
                Op.POP,
                new Constant(3),
                Op.POP,
                new Constant(3),
                Op.POP,
                new Constant(3),
                Op.POP,
                new Constant(3),
                Op.POP,
                Op.UNKNOWN,
                Op.POP,
                Op.UNKNOWN,
                Op.POP,
                Op.RETURN));
    assertEquals(
        Map.of("lambda$sample(Ljava/lang/Object;)V", expected),
        AsmLambdaBodyReader.read(writer.toByteArray()));
  }
}
