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
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.ConstantDynamic;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Label;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import run.ratchet.ri.payload.LambdaBody.ClassLiteral;
import run.ratchet.ri.payload.LambdaBody.Constant;
import run.ratchet.ri.payload.LambdaBody.Invoke;
import run.ratchet.ri.payload.LambdaBody.InvokeKind;
import run.ratchet.ri.payload.LambdaBody.Load;
import run.ratchet.ri.payload.LambdaBody.Op;
import run.ratchet.ri.payload.LambdaBody.Store;
import run.ratchet.ri.payload.LambdaBody.Unsupported;

@EnabledForJreRange(min = JRE.JAVA_25)
class LambdaBodyReaderIT {
  private final List<String> mismatches = new ArrayList<>();
  private int bodies;
  private boolean unsupported;
  private boolean classLiteral;
  private boolean store;
  private boolean constructor;

  @Test
  void packagedJarSelectsClassFileReader() throws Exception {
    var resource = LambdaBodyReader.class.getResource("LambdaBodyReader.class");
    assertTrue(resource.toString().contains("META-INF/versions/25/"), resource::toString);
    Class.forName("run.ratchet.ri.payload.ClassFileLambdaBodyReader");
  }

  @Test
  void matchesAsmAcrossJdkAndTestClasses() throws Exception {
    compare(Path.of(URI.create("jrt:/")));
    compare(Path.of(getClass().getProtectionDomain().getCodeSource().getLocation().toURI()));
    assertTrue(mismatches.isEmpty(), () -> String.join("\n", mismatches));
    assertTrue(bodies >= 1000, () -> "Compared only " + bodies + " lambda bodies");
    assertTrue(unsupported, "No unsupported instruction");
    assertTrue(classLiteral, "No class literal");
    assertTrue(store, "No store");
    assertTrue(constructor, "No constructor call");
  }

  private void compare(Path root) throws IOException {
    int classes = 0;
    try (var paths = Files.walk(root)) {
      var files = paths.filter(path -> path.toString().endsWith(".class")).iterator();
      while (files.hasNext()) {
        Path file = files.next();
        byte[] bytes = Files.readAllBytes(file);
        var expected = AsmLambdaBodyReader.read(bytes);
        var actual = LambdaBodyReader.read(bytes);
        classes++;
        bodies += expected.size();
        if (!expected.equals(actual) && mismatches.size() < 5) {
          var methods = new HashSet<>(expected.keySet());
          methods.addAll(actual.keySet());
          for (String method : methods) {
            if (Objects.equals(expected.get(method), actual.get(method))) continue;
            mismatches.add(
                """
                %s %s
                ASM: %s
                JDK: %s
                """
                    .formatted(file, method, expected.get(method), actual.get(method)));
            if (mismatches.size() == 5) break;
          }
        }
        for (var body : expected.values()) {
          for (var instruction : body.instructions()) {
            unsupported |= instruction instanceof Unsupported;
            classLiteral |= instruction instanceof ClassLiteral;
            store |= instruction instanceof Store;
            constructor |=
                instruction instanceof Invoke call && call.kind() == InvokeKind.CONSTRUCTOR;
          }
        }
      }
    }
    assertTrue(classes > 0, () -> "No classes under " + root);
  }

  @Test
  void normalizesRareEncodings() {
    var writer = new ClassWriter(0);
    writer.visit(Opcodes.V17, Opcodes.ACC_PUBLIC, "Rare", null, "java/lang/Object", null);
    var method = writer.visitMethod(Opcodes.ACC_STATIC, "lambda$rare", "([I)V", null, null);
    method.visitCode();
    var bootstrap =
        new Handle(
            Opcodes.H_INVOKESTATIC,
            "java/lang/invoke/ConstantBootstraps",
            "nullConstant",
            "(Ljava/lang/invoke/MethodHandles$Lookup;Ljava/lang/String;Ljava/lang/Class;)Ljava/lang/Object;",
            false);
    method.visitLdcInsn(new ConstantDynamic("_", "Ljava/lang/Object;", bootstrap));
    method.visitInsn(Opcodes.POP);
    method.visitLdcInsn(bootstrap);
    method.visitInsn(Opcodes.POP);
    method.visitLdcInsn(Type.getMethodType("()V"));
    method.visitInsn(Opcodes.POP);
    method.visitInsn(Opcodes.ICONST_1);
    method.visitVarInsn(Opcodes.ISTORE, 300);
    method.visitIincInsn(300, 1);
    method.visitVarInsn(Opcodes.ILOAD, 300);
    method.visitInsn(Opcodes.POP);
    for (int i = 0; i < 256; i++) writer.newConst(i);
    method.visitLdcInsn("wide");
    method.visitInsn(Opcodes.POP);
    method.visitLdcInsn(Type.getType("[I"));
    method.visitInsn(Opcodes.POP);
    method.visitVarInsn(Opcodes.ALOAD, 0);
    method.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "[I", "clone", "()Ljava/lang/Object;", false);
    method.visitInsn(Opcodes.POP);
    var end = new Label();
    method.visitJumpInsn(200, end); // GOTO_W
    method.visitLabel(end);
    method.visitFrame(Opcodes.F_SAME, 0, null, 0, null);
    method.visitInsn(Opcodes.RETURN);
    method.visitMaxs(1, 301);
    method.visitEnd();
    writer.visitEnd();

    byte[] bytes = writer.toByteArray();
    var actual = LambdaBodyReader.read(bytes);
    assertEquals(AsmLambdaBodyReader.read(bytes), actual);
    assertEquals(
        List.of(
            Op.UNKNOWN,
            Op.POP,
            Op.UNKNOWN,
            Op.POP,
            Op.UNKNOWN,
            Op.POP,
            new Constant(1),
            new Store(300),
            new Unsupported(Opcodes.IINC),
            new Load(300),
            Op.POP,
            new Constant("wide"),
            Op.POP,
            new ClassLiteral("[I"),
            Op.POP,
            new Load(0),
            new Invoke("[I", "clone", "()Ljava/lang/Object;", InvokeKind.INSTANCE),
            Op.POP,
            new Unsupported(Opcodes.GOTO),
            Op.RETURN),
        actual.get("lambda$rare([I)V").instructions());
  }

  @Test
  void rejectsInvalidClassVersion() {
    var writer = new ClassWriter(0);
    writer.visit(0x7fff, Opcodes.ACC_PUBLIC, "Invalid", null, "java/lang/Object", null);
    byte[] bytes = writer.toByteArray();
    assertThrows(IllegalArgumentException.class, () -> AsmLambdaBodyReader.read(bytes));
    assertThrows(IllegalArgumentException.class, () -> LambdaBodyReader.read(bytes));
  }
}
