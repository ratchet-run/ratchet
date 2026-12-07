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
package run.ratchet.quarkus.deployment;

import static java.lang.invoke.LambdaMetafactory.FLAG_MARKERS;
import static java.lang.invoke.LambdaMetafactory.FLAG_SERIALIZABLE;

import io.quarkus.deployment.builditem.nativeimage.LambdaReflectionBuildItem;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.Handle;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

final class RatchetLambdaMetadata {

  private RatchetLambdaMetadata() {}

  record Scan(List<LambdaReflectionBuildItem> methods, boolean initializerLambda) {}

  /** Finds serializable lambda call sites in method bodies and initializers. */
  static Scan scan(byte[] bytecode) {
    var reader = new ClassReader(bytecode);
    var declaringClass = reader.getClassName().replace('/', '.');
    var entries = new LinkedHashSet<LambdaReflectionBuildItem>();
    var visitor =
        new ClassVisitor(Opcodes.ASM9) {
          boolean initializerLambda;

          @Override
          public MethodVisitor visitMethod(
              int access, String name, String descriptor, String signature, String[] exceptions) {
            // The compiler repeats the original call sites here to reconstruct deserialized
            // lambdas.
            if (name.equals("$deserializeLambda$")) {
              return null;
            }
            boolean initializer = name.equals("<init>") || name.equals("<clinit>");
            return new MethodVisitor(Opcodes.ASM9) {
              @Override
              public void visitInvokeDynamicInsn(
                  String invokeName,
                  String invocationDescriptor,
                  Handle bootstrap,
                  Object... args) {
                if (!isSerializableLambda(bootstrap, args)) {
                  return;
                }
                if (initializer) {
                  initializerLambda = true;
                  return;
                }
                var interfaces = lambdaInterfaces(invocationDescriptor, args);
                var parameterTypes =
                    Arrays.stream(Type.getArgumentTypes(descriptor))
                        .map(Type::getClassName)
                        .toArray(String[]::new);
                entries.add(
                    LambdaReflectionBuildItem.builder(declaringClass, name)
                        .parameterTypes(parameterTypes)
                        .interfaces(interfaces)
                        .build());
              }
            };
          }
        };
    reader.accept(visitor, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
    return new Scan(List.copyOf(entries), visitor.initializerLambda);
  }

  private static boolean isSerializableLambda(Handle bootstrap, Object[] args) {
    return bootstrap.getTag() == Opcodes.H_INVOKESTATIC
        && bootstrap.getOwner().equals("java/lang/invoke/LambdaMetafactory")
        && bootstrap.getName().equals("altMetafactory")
        && args.length >= 4
        && args[3] instanceof Integer flags
        && (flags & FLAG_SERIALIZABLE) != 0;
  }

  private static String[] lambdaInterfaces(String descriptor, Object[] args) {
    var interfaces = new LinkedHashSet<String>();
    interfaces.add(Type.getReturnType(descriptor).getClassName());
    if (((Integer) args[3] & FLAG_MARKERS) != 0) {
      var markerCount = (Integer) args[4];
      for (int index = 0; index < markerCount; index++) {
        interfaces.add(((Type) args[5 + index]).getClassName());
      }
    }
    return interfaces.toArray(String[]::new);
  }
}
