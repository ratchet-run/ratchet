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
package run.ratchet.ri.security;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.lang.constant.MethodTypeDesc;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.jboss.logging.Logger;
import run.ratchet.api.RatchetOptions;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.entity.JobPayload;

/**
 * Validates job payload structure and type safety at creation time (fail-fast). Checks class
 * loadability, method signature, argument count, and type compatibility including autoboxing.
 *
 * <p>For security validation (class policy, method visibility), see {@link JobSecurityValidator}.
 *
 * @see JobSecurityValidator
 */
@ApplicationScoped
public class JobPayloadInputValidator {

  private static final JobPayloadConverter JOB_PAYLOAD_CONVERTER = new JobPayloadConverter();

  private static final Logger log = Logger.getLogger(JobPayloadInputValidator.class);
  private static final int MAX_CLASS_NAME_LENGTH = 512;
  private static final Pattern CLASS_NAME =
      Pattern.compile(
          "[\\p{javaJavaIdentifierStart}][\\p{javaJavaIdentifierPart}]*"
              + "(\\.[\\p{javaJavaIdentifierStart}][\\p{javaJavaIdentifierPart}]*)*");

  private final long maxPayloadBytes;

  /** Map of primitive types to their corresponding wrapper types. */
  private static final Map<Class<?>, Class<?>> PRIMITIVE_TO_WRAPPER =
      Map.of(
          boolean.class, Boolean.class,
          byte.class, Byte.class,
          char.class, Character.class,
          short.class, Short.class,
          int.class, Integer.class,
          long.class, Long.class,
          float.class, Float.class,
          double.class, Double.class);

  /** Creates a validator using Ratchet's default payload limit. */
  public JobPayloadInputValidator() {
    this(RatchetOptions.defaults());
  }

  /** Creates a validator using the configured serialized-payload limit. */
  @Inject
  public JobPayloadInputValidator(RatchetOptions options) {
    this.maxPayloadBytes = Math.multiplyExact((long) options.payload().maxPayloadKb(), 1024L);
  }

  /** Ordinary dispatched tasks must have every runtime argument permanently filled. */
  public static void requireBoundTaskArguments(JobPayload payload) {
    if (payload.runtimeArgIndexes() != null) {
      throw new IllegalStateException(
          "The earlier job's result was unavailable. Check result truncation"
              + " (ratchet.jobs.max-result-bytes), payload size (ratchet.payload.max-payload-kb)"
              + " and keys (ratchet.encryption.keys). A retry cannot recover the result.");
    }
  }

  /** Check primitive arguments after the resolver has had a chance to supply missing values. */
  public static void requireResolvedTaskArguments(JobPayload payload) {
    if (payload.args() != null && payload.args().contains(null)) {
      MethodTypeDesc method = MethodTypeDesc.ofDescriptor(payload.methodDescriptor());
      for (int i = 0; i < method.parameterCount() && i < payload.args().size(); i++) {
        if (payload.args().get(i) == null && method.parameterType(i).isPrimitive()) {
          throw new IllegalStateException("Cannot pass null to primitive parameter " + i);
        }
      }
    }
  }

  public void validateAtCreation(JobPayload payload) {
    if (payload == null) {
      throw new IllegalArgumentException("Job payload cannot be null");
    }

    List<String> errors = new ArrayList<>();
    Class<?> targetClass = validateTargetClass(payload, errors);
    validateMethodName(payload, errors);
    validateMethodDescriptor(payload, errors);
    validateSignatureIfPossible(payload, targetClass, errors);
    throwIfErrors(errors, payload);
    validateSerializedSize(payload);
  }

  private void validateSerializedSize(JobPayload payload) {
    // Revalidation replaces, rather than layers over, a prior attempt. Clear first so a serializer
    // failure or a newly-oversized representation cannot leave older accepted JSON staged.
    JOB_PAYLOAD_CONVERTER.discardPreparedSerialization(payload);
    String serialized = PayloadSerializerHolder.get().serialize(payload, maxPayloadBytes);
    if (serialized == null) {
      throw new IllegalArgumentException(
          "PayloadSerializer returned null for a non-null JobPayload");
    }
    JOB_PAYLOAD_CONVERTER.prepareForPersistence(payload, serialized);
  }

  private boolean isNullOrEmpty(String value) {
    return value == null || value.isEmpty();
  }

  private boolean isTypeIncompatible(Class<?> expected, Class<?> provided) {
    if (expected.isAssignableFrom(provided)) {
      return false;
    }

    if (expected.isPrimitive()) {
      Class<?> wrapper = PRIMITIVE_TO_WRAPPER.get(expected);
      return wrapper == null || !wrapper.isAssignableFrom(provided);
    }
    if (provided.isPrimitive()) {
      Class<?> wrapper = PRIMITIVE_TO_WRAPPER.get(provided);
      return wrapper == null || !expected.isAssignableFrom(wrapper);
    }

    return true;
  }

  private void throwIfErrors(List<String> errors, JobPayload payload) {
    if (!errors.isEmpty()) {
      String errorMessage = "Job payload validation failed:\n" + String.join("\n", errors);
      log.error(errorMessage);
      throw new IllegalArgumentException(errorMessage);
    }
    log.debugf("Job payload validated successfully: %s.%s", payload.target(), payload.method());
  }

  private void validateMethodDescriptor(JobPayload payload, List<String> errors) {
    if (isNullOrEmpty(payload.methodDescriptor())) {
      errors.add("Method descriptor cannot be null or empty");
    }
  }

  private void validateMethodName(JobPayload payload, List<String> errors) {
    if (isNullOrEmpty(payload.method())) {
      errors.add("Method name cannot be null or empty");
    }
  }

  private void validateMethodSignature(Class<?> clazz, JobPayload payload, List<String> errors) {
    try {
      Method method = MethodLookup.findMethod(clazz, payload);
      if (method == null) {
        Method nonPublic = MethodLookup.findDeclaredMethod(clazz, payload);
        if (nonPublic != null) {
          String visibility =
              Modifier.isPrivate(nonPublic.getModifiers())
                  ? "private"
                  : Modifier.isProtected(nonPublic.getModifiers())
                      ? "protected"
                      : "package-private";
          errors.add(
              "Method "
                  + payload.method()
                  + " in class "
                  + payload.target()
                  + " is "
                  + visibility
                  + " -- only public methods can be scheduled as jobs. "
                  + "Change the method visibility to public.");
        } else {
          errors.add(
              "Method "
                  + payload.method()
                  + " with descriptor "
                  + payload.methodDescriptor()
                  + " not found in class "
                  + payload.target());
        }
        return;
      }

      Class<?>[] paramTypes = payload.parameterTypes();
      Class<?>[] methodParamTypes = method.getParameterTypes();
      List<Object> args = payload.args();

      if (args == null) {
        errors.add("Arguments cannot be null");
        return;
      }

      List<Integer> runtimeIndexes = payload.runtimeArgIndexes();
      if (runtimeIndexes != null) {
        if (runtimeIndexes.size() != args.size()) {
          errors.add("Runtime argument index count must equal argument count");
        } else {
          for (int i = 0; i < runtimeIndexes.size(); i++) {
            Integer index = runtimeIndexes.get(i);
            if (index != null) {
              if (index < 0) {
                errors.add("Runtime argument index at position " + i + " must be non-negative");
              }
              if (args.get(i) != null) {
                errors.add("Runtime argument at position " + i + " must be null in storage");
              }
            }
          }
        }
      }

      // Empty args remain allowed for batch progress hooks and workflow-condition references,
      // whose arguments are supplied outside the payload. Job callbacks declare runtime slots.
      if (!args.isEmpty() && args.size() != methodParamTypes.length) {
        errors.add(
            "Argument count mismatch: expected "
                + methodParamTypes.length
                + " parameters, but payload has "
                + args.size());
        return;
      }

      if (paramTypes.length != methodParamTypes.length) {
        errors.add(
            "Argument count mismatch: expected "
                + methodParamTypes.length
                + " parameters, but payload has "
                + paramTypes.length);
        return;
      }

      for (int i = 0; i < paramTypes.length; i++) {
        Class<?> expectedType = methodParamTypes[i];
        Class<?> providedType = paramTypes[i];

        if (isTypeIncompatible(expectedType, providedType)) {
          errors.add(
              "Argument type mismatch at position "
                  + i
                  + ": expected "
                  + expectedType.getName()
                  + ", but payload has "
                  + providedType.getName());
        }

        if (i < args.size()) {
          Object arg = args.get(i);
          if (arg != null
              && !isEnumName(expectedType, arg)
              && isTypeIncompatible(expectedType, arg.getClass())) {
            errors.add(
                "Argument value at position "
                    + i
                    + " is of type "
                    + arg.getClass().getName()
                    + ", but method expects "
                    + expectedType.getName());
          }
        }
      }
    } catch (Exception | LinkageError e) {
      log.errorf(
          e, "Failed to validate method signature for %s.%s", payload.target(), payload.method());
      errors.add("Failed to validate method signature: " + e);
    }
  }

  private static boolean isEnumName(Class<?> type, Object value) {
    if (!type.isEnum() || !(value instanceof String name)) return false;
    try {
      return type.getDeclaredField(name).isEnumConstant();
    } catch (NoSuchFieldException | SecurityException ignored) {
      return false;
    }
  }

  private void validateSignatureIfPossible(
      JobPayload payload, Class<?> targetClass, List<String> errors) {
    if (isNullOrEmpty(payload.target())
        || isNullOrEmpty(payload.method())
        || isNullOrEmpty(payload.methodDescriptor())) {
      return;
    }
    String classNameError = classNameError(payload.target());
    if (classNameError != null) {
      return;
    }
    if (targetClass == null) {
      return;
    }
    try {
      validateMethodSignature(targetClass, payload, errors);
    } catch (Exception | LinkageError e) {
      log.errorf(
          e, "Failed to validate method signature for %s.%s", payload.target(), payload.method());
      errors.add("Failed to validate method signature: " + e);
    }
  }

  private Class<?> validateTargetClass(JobPayload payload, List<String> errors) {
    if (isNullOrEmpty(payload.target())) {
      errors.add("Target class cannot be null or empty");
      return null;
    }
    String classNameError = classNameError(payload.target());
    if (classNameError != null) {
      errors.add(classNameError);
      return null;
    }
    try {
      return Class.forName(payload.target(), false, Thread.currentThread().getContextClassLoader());
    } catch (ClassNotFoundException e) {
      errors.add("Target class not found: " + payload.target() + " - " + e.getMessage());
    } catch (Exception | LinkageError e) {
      log.errorf(e, "Cannot load target class %s", payload.target());
      errors.add("Cannot load target class " + payload.target() + ": " + e);
    }
    return null;
  }

  private String classNameError(String className) {
    if (className.length() > MAX_CLASS_NAME_LENGTH) {
      return "Target class name is too long: " + className.length() + " characters";
    }
    if (className.indexOf('\0') >= 0
        || className.contains("..")
        || !CLASS_NAME.matcher(className).matches()) {
      return "Target class name contains invalid characters: " + className;
    }
    return null;
  }
}
