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

import java.lang.classfile.ClassFile;
import java.lang.classfile.Instruction;
import java.lang.classfile.Opcode;
import java.lang.classfile.constantpool.ClassEntry;
import java.lang.classfile.constantpool.ConstantDynamicEntry;
import java.lang.classfile.constantpool.MethodHandleEntry;
import java.lang.classfile.constantpool.MethodTypeEntry;
import java.lang.classfile.instruction.ConstantInstruction;
import java.lang.classfile.instruction.ConstantInstruction.LoadConstantInstruction;
import java.lang.classfile.instruction.FieldInstruction;
import java.lang.classfile.instruction.InvokeInstruction;
import java.lang.classfile.instruction.LoadInstruction;
import java.lang.classfile.instruction.NewObjectInstruction;
import java.lang.classfile.instruction.ReturnInstruction;
import java.lang.classfile.instruction.StoreInstruction;
import java.lang.reflect.AccessFlag;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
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

/** Reads lambda bodies with the JDK's class file API. The result must match the ASM reader's. */
final class ClassFileLambdaBodyReader {
  private ClassFileLambdaBodyReader() {}

  static Map<String, LambdaBody> read(byte[] bytes) {
    var parser =
        ClassFile.of(
            ClassFile.DebugElementsOption.DROP_DEBUG,
            ClassFile.LineNumbersOption.DROP_LINE_NUMBERS);
    Map<String, LambdaBody> bodies = new HashMap<>();
    for (var method : parser.parse(bytes).methods()) {
      String name = method.methodName().stringValue();
      if (!name.startsWith("lambda$")) continue;
      var instructions = new ArrayList<LambdaBody.Instruction>();
      method
          .code()
          .ifPresent(
              code -> {
                for (var element : code) {
                  if (element instanceof Instruction insn) instructions.add(instruction(insn));
                }
              });
      bodies.put(
          name + method.methodType().stringValue(),
          new LambdaBody(method.flags().has(AccessFlag.STATIC), instructions));
    }
    return Map.copyOf(bodies);
  }

  private static LambdaBody.Instruction instruction(Instruction insn) {
    Opcode opcode = insn.opcode();
    return switch (insn) {
      case LoadInstruction load -> new Load(load.slot());
      case StoreInstruction store -> new Store(store.slot());
      case LoadConstantInstruction ldc -> constant(ldc);
      case ConstantInstruction c ->
          new Constant(opcode == Opcode.ACONST_NULL ? null : c.constantValue());
      case FieldInstruction field when opcode == Opcode.GETSTATIC || opcode == Opcode.GETFIELD ->
          new ReadField(
              field.owner().asInternalName(),
              field.name().stringValue(),
              opcode == Opcode.GETSTATIC);
      case NewObjectInstruction allocation ->
          new NewObject(allocation.className().asInternalName());
      case InvokeInstruction call -> {
        String name = call.name().stringValue();
        InvokeKind kind = InvokeKind.INSTANCE;
        if (opcode == Opcode.INVOKESTATIC) kind = InvokeKind.STATIC;
        if (opcode == Opcode.INVOKESPECIAL && "<init>".equals(name)) kind = InvokeKind.CONSTRUCTOR;
        yield new Invoke(call.owner().asInternalName(), name, call.type().stringValue(), kind);
      }
      case ReturnInstruction _ -> opcode == Opcode.RETURN ? Op.RETURN : Op.RETURN_VALUE;
      default -> operation(opcode);
    };
  }

  private static LambdaBody.Instruction constant(LoadConstantInstruction ldc) {
    return switch (ldc.constantEntry()) {
      case ClassEntry type -> new ClassLiteral(type.asSymbol().descriptorString());
      case ConstantDynamicEntry _, MethodHandleEntry _, MethodTypeEntry _ -> Op.UNKNOWN;
      default -> new Constant(ldc.constantValue());
    };
  }

  private static LambdaBody.Instruction operation(Opcode opcode) {
    return switch (opcode) {
      case IADD -> Op.ADD;
      case ISUB -> Op.SUBTRACT;
      case IMUL -> Op.MULTIPLY;
      case IDIV -> Op.DIVIDE;
      case IREM -> Op.REMAINDER;
      case POP -> Op.POP;
      case DUP -> Op.DUP;
      case GOTO_W -> new Unsupported(Opcode.GOTO.bytecode());
      case JSR_W -> new Unsupported(Opcode.JSR.bytecode());
      case IINC_W -> new Unsupported(Opcode.IINC.bytecode());
      case RET_W -> new Unsupported(Opcode.RET.bytecode());
      case Opcode other -> new Unsupported(other.bytecode());
    };
  }
}
