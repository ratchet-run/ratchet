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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.ClassNode;
import org.objectweb.asm.tree.FieldInsnNode;
import org.objectweb.asm.tree.IntInsnNode;
import org.objectweb.asm.tree.LdcInsnNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.MethodNode;
import org.objectweb.asm.tree.TypeInsnNode;
import org.objectweb.asm.tree.VarInsnNode;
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

final class AsmLambdaBodyReader {
  private AsmLambdaBodyReader() {}

  static Map<String, LambdaBody> read(byte[] bytes) {
    ClassNode owner = new ClassNode();
    new ClassReader(bytes).accept(owner, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
    Map<String, LambdaBody> bodies = new HashMap<>();
    for (MethodNode method : owner.methods) {
      if (!method.name.startsWith("lambda$")) continue;
      var instructions = new ArrayList<Instruction>();
      for (AbstractInsnNode node : method.instructions) {
        if (node.getOpcode() >= 0) instructions.add(instruction(node));
      }
      bodies.put(
          method.name + method.desc,
          new LambdaBody((method.access & Opcodes.ACC_STATIC) != 0, instructions));
    }
    return Map.copyOf(bodies);
  }

  private static Instruction instruction(AbstractInsnNode node) {
    int opcode = node.getOpcode();
    return switch (opcode) {
      case Opcodes.ACONST_NULL -> new Constant(null);
      case Opcodes.ICONST_M1,
          Opcodes.ICONST_0,
          Opcodes.ICONST_1,
          Opcodes.ICONST_2,
          Opcodes.ICONST_3,
          Opcodes.ICONST_4,
          Opcodes.ICONST_5 ->
          new Constant(opcode - Opcodes.ICONST_0);
      case Opcodes.LCONST_0, Opcodes.LCONST_1 -> new Constant((long) (opcode - Opcodes.LCONST_0));
      case Opcodes.FCONST_0, Opcodes.FCONST_1, Opcodes.FCONST_2 ->
          new Constant((float) (opcode - Opcodes.FCONST_0));
      case Opcodes.DCONST_0, Opcodes.DCONST_1 -> new Constant((double) (opcode - Opcodes.DCONST_0));
      case Opcodes.BIPUSH, Opcodes.SIPUSH -> new Constant(((IntInsnNode) node).operand);
      case Opcodes.LDC -> constant(((LdcInsnNode) node).cst);
      case Opcodes.ALOAD, Opcodes.ILOAD, Opcodes.LLOAD, Opcodes.FLOAD, Opcodes.DLOAD ->
          new Load(((VarInsnNode) node).var);
      case Opcodes.ASTORE, Opcodes.ISTORE, Opcodes.LSTORE, Opcodes.FSTORE, Opcodes.DSTORE ->
          new Store(((VarInsnNode) node).var);
      case Opcodes.IADD -> Op.ADD;
      case Opcodes.ISUB -> Op.SUBTRACT;
      case Opcodes.IMUL -> Op.MULTIPLY;
      case Opcodes.IDIV -> Op.DIVIDE;
      case Opcodes.IREM -> Op.REMAINDER;
      case Opcodes.POP -> Op.POP;
      case Opcodes.DUP -> Op.DUP;
      case Opcodes.GETFIELD, Opcodes.GETSTATIC -> {
        FieldInsnNode field = (FieldInsnNode) node;
        yield new ReadField(field.owner, field.name, opcode == Opcodes.GETSTATIC);
      }
      case Opcodes.NEW -> new NewObject(((TypeInsnNode) node).desc);
      case Opcodes.INVOKESPECIAL,
          Opcodes.INVOKESTATIC,
          Opcodes.INVOKEVIRTUAL,
          Opcodes.INVOKEINTERFACE -> {
        MethodInsnNode method = (MethodInsnNode) node;
        InvokeKind kind = InvokeKind.INSTANCE;
        if (opcode == Opcodes.INVOKESTATIC) kind = InvokeKind.STATIC;
        if (opcode == Opcodes.INVOKESPECIAL && "<init>".equals(method.name)) {
          kind = InvokeKind.CONSTRUCTOR;
        }
        yield new Invoke(method.owner, method.name, method.desc, kind);
      }
      case Opcodes.RETURN -> Op.RETURN;
      case Opcodes.IRETURN, Opcodes.LRETURN, Opcodes.FRETURN, Opcodes.DRETURN, Opcodes.ARETURN ->
          Op.RETURN_VALUE;
      default -> new Unsupported(opcode);
    };
  }

  private static Instruction constant(Object value) {
    if (value instanceof Type type && type.getSort() != Type.METHOD) {
      return new ClassLiteral(type.getDescriptor());
    }
    if (value instanceof Integer
        || value instanceof Long
        || value instanceof Float
        || value instanceof Double
        || value instanceof String) {
      return new Constant(value);
    }
    return Op.UNKNOWN;
  }
}
