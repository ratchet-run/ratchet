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

import java.util.List;

/** Normalized instructions for one synthetic lambda method, independent of class file encoding. */
record LambdaBody(boolean isStatic, List<Instruction> instructions) {
  LambdaBody {
    instructions = List.copyOf(instructions);
  }

  sealed interface Instruction {}

  record Constant(Object value) implements Instruction {}

  record ClassLiteral(String descriptor) implements Instruction {}

  record Load(int slot) implements Instruction {}

  record Store(int slot) implements Instruction {}

  enum Op implements Instruction {
    UNKNOWN,
    ADD,
    SUBTRACT,
    MULTIPLY,
    DIVIDE,
    REMAINDER,
    POP,
    DUP,
    RETURN,
    RETURN_VALUE
  }

  record ReadField(String owner, String name, boolean isStatic) implements Instruction {}

  record NewObject(String owner) implements Instruction {}

  enum InvokeKind {
    STATIC,
    CONSTRUCTOR,
    INSTANCE
  }

  record Invoke(String owner, String name, String descriptor, InvokeKind kind)
      implements Instruction {}

  record Unsupported(int opcode) implements Instruction {}
}
