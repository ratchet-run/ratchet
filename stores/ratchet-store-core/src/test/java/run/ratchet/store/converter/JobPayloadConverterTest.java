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
package run.ratchet.store.converter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import jakarta.json.bind.JsonbBuilder;
import java.io.ObjectStreamClass;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.store.entity.JobPayload;

class JobPayloadConverterTest {
  @Test
  void explicitNullIndexesAndNullIndexListRoundTrip() {
    JobPayload payload =
        new JobPayload(
            "Target",
            "callback",
            "(Ljava/lang/String;Ljava/lang/Object;Ljava/lang/String;)V",
            true,
            Arrays.asList("before", null, "after"),
            Arrays.asList(null, 0, null));
    assertEquals(
        payload, converter.convertToEntityAttribute(converter.convertToDatabaseColumn(payload)));
    String json =
        """
        {"target":"Target","method":"callback","methodDescriptor":"()V",
         "isStatic":true,"args":[],"runtimeArgIndexes":null}
        """;
    assertNull(converter.convertToEntityAttribute(json).runtimeArgIndexes());
  }

  private final JobPayloadConverter converter = new JobPayloadConverter();

  @Test
  void runtimeSlotsRoundTripAndAbsentIndexesRemainNull() {
    JobPayload payload =
        new JobPayload(
            "Target",
            "callback",
            "(Ljava/lang/String;Ljava/lang/Object;)V",
            true,
            Arrays.asList("c", null),
            Arrays.asList(null, 0));
    String json = converter.convertToDatabaseColumn(payload);
    JobPayload restored = converter.convertToEntityAttribute(json);
    assertEquals(payload, restored);
    Map<?, ?> parsed = JsonbBuilder.create().fromJson(json, Map.class);
    assertEquals(Arrays.asList(null, 0), restored.runtimeArgIndexes());
    assertEquals(Arrays.asList("c", null), parsed.get("args"));

    String ordinaryJson = converter.convertToDatabaseColumn(samplePayload());
    Map<?, ?> ordinary = JsonbBuilder.create().fromJson(ordinaryJson, Map.class);
    assertEquals(false, ordinary.containsKey("runtimeArgIndexes"));
    assertNull(converter.convertToEntityAttribute(ordinaryJson).runtimeArgIndexes());
  }

  @Test
  void roundtrip_preservesAllFields() {
    JobPayload original = samplePayload();
    String json = converter.convertToDatabaseColumn(original);
    JobPayload restored = converter.convertToEntityAttribute(json);

    assertEquals(original.target(), restored.target());
    assertEquals(original.method(), restored.method());
    assertEquals(original.methodDescriptor(), restored.methodDescriptor());
    assertEquals(original.isStatic(), restored.isStatic());
    assertEquals(original.args(), restored.args());
  }

  @Test
  void nullAttribute_returnsNullJson() {
    assertNull(converter.convertToDatabaseColumn(null));
  }

  @Test
  void nullDbData_returnsNullPayload() {
    assertNull(converter.convertToEntityAttribute(null));
  }

  @Test
  void emptyString_returnsNull() {
    assertNull(converter.convertToEntityAttribute(""));
  }

  @Test
  void producesValidJson() {
    String json = converter.convertToDatabaseColumn(samplePayload());
    Map<?, ?> parsed = JsonbBuilder.create().fromJson(json, Map.class);

    assertEquals("com.example.MyService", parsed.get("target"));
    assertEquals("process", parsed.get("method"));
    assertEquals("(Ljava/lang/String;)V", parsed.get("methodDescriptor"));
    assertEquals(true, parsed.get("isStatic"));
    assertEquals(List.of("hello"), parsed.get("args"));
    assertEquals(
        Set.of("target", "method", "methodDescriptor", "isStatic", "args"), parsed.keySet());
  }

  @Test
  void customSerializerFailureKeepsItsCause() {
    var serializer = mock(PayloadSerializer.class);
    var cause = new IllegalStateException("malformed");
    when(serializer.deserialize("broken", JobPayload.class)).thenThrow(cause);
    PayloadSerializer previous = PayloadSerializerHolder.get();
    try {
      PayloadSerializerHolder.set(serializer);
      var failure =
          assertThrows(
              IllegalArgumentException.class, () -> converter.convertToEntityAttribute("broken"));
      assertEquals("JobPayload deserialization error", failure.getMessage());
      assertSame(cause, failure.getCause());
    } finally {
      PayloadSerializerHolder.set(previous);
    }
  }

  @Test
  void malformedJson_throwsException() {
    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class,
            () -> converter.convertToEntityAttribute("{not valid json"));

    assertEquals("JobPayload deserialization error", thrown.getMessage());
    assertInstanceOf(IllegalArgumentException.class, thrown.getCause());
  }

  @Test
  void roundtrip_preservesEmptyArgs() {
    JobPayload original =
        new JobPayload("com.example.MyService", "ping", "()V", true, List.of(), null);

    JobPayload restored =
        converter.convertToEntityAttribute(converter.convertToDatabaseColumn(original));

    assertEquals(List.of(), restored.args());
  }

  @Test
  void roundtrip_preservesComplexArgs() {
    JobPayload original =
        new JobPayload(
            "com.example.MyService",
            "process",
            "(Ljava/util/Map;)V",
            true,
            List.of(Map.of("nested", List.of("a", "b"), "enabled", true)),
            null);

    JobPayload restored =
        converter.convertToEntityAttribute(converter.convertToDatabaseColumn(original));

    assertEquals(original.args(), restored.args());
  }

  @Test
  void javaSerializationUid_matchesFormerRecordContract() {
    assertEquals(0L, ObjectStreamClass.lookup(JobPayload.class).getSerialVersionUID());
  }

  @Test
  void preparedSerialization_isReusedUntilExplicitlyDiscarded() {
    JobPayload payload = samplePayload();
    String normalJson = converter.convertToDatabaseColumn(payload);

    converter.beginPreparationScope();
    try {
      converter.prepareForPersistence(payload, "validated-json");
      assertEquals("validated-json", converter.convertToDatabaseColumn(payload));
    } finally {
      converter.endPreparationScope();
    }

    assertEquals(normalJson, converter.convertToDatabaseColumn(payload));
  }

  @Test
  void preparedSerialization_usesPayloadIdentityRatherThanRecordEquality() {
    JobPayload first = samplePayload();
    JobPayload equalButDistinct = samplePayload();
    String normalJson = converter.convertToDatabaseColumn(equalButDistinct);

    converter.beginPreparationScope();
    try {
      converter.prepareForPersistence(first, "first-only");
      assertEquals(normalJson, converter.convertToDatabaseColumn(equalButDistinct));
    } finally {
      converter.endPreparationScope();
    }
  }

  @Test
  void preparationOutsideSubmissionScope_isNotRetained() {
    JobPayload payload = samplePayload();
    String normalJson = converter.convertToDatabaseColumn(payload);

    converter.prepareForPersistence(payload, "unscoped-json");

    assertEquals(normalJson, converter.convertToDatabaseColumn(payload));
  }

  @Test
  void preparationScopes_preserveOuterSubmissionAcrossNestedSubmission() {
    JobPayload outer = samplePayload();
    JobPayload inner = new JobPayload("com.example.Nested", "run", "()V", true, List.of(), null);
    String normalOuter = converter.convertToDatabaseColumn(outer);
    String normalInner = converter.convertToDatabaseColumn(inner);

    converter.beginPreparationScope();
    try {
      converter.prepareForPersistence(outer, "outer-json");
      converter.beginPreparationScope();
      try {
        converter.prepareForPersistence(inner, "inner-json");
        assertEquals("outer-json", converter.convertToDatabaseColumn(outer));
        assertEquals("inner-json", converter.convertToDatabaseColumn(inner));
      } finally {
        converter.endPreparationScope();
      }

      assertEquals("outer-json", converter.convertToDatabaseColumn(outer));
      assertEquals(normalInner, converter.convertToDatabaseColumn(inner));
    } finally {
      converter.endPreparationScope();
    }

    assertEquals(normalOuter, converter.convertToDatabaseColumn(outer));
  }

  @Test
  void nestedRevalidationOfSamePayloadIdentity_preservesOuterSerialization() {
    JobPayload payload = samplePayload();

    converter.beginPreparationScope();
    try {
      converter.prepareForPersistence(payload, "outer-json");
      converter.beginPreparationScope();
      try {
        converter.discardPreparedSerialization(payload);
        converter.prepareForPersistence(payload, "inner-json");
        assertEquals("inner-json", converter.convertToDatabaseColumn(payload));
      } finally {
        converter.endPreparationScope();
      }

      assertEquals("outer-json", converter.convertToDatabaseColumn(payload));
    } finally {
      converter.endPreparationScope();
    }
  }

  private JobPayload samplePayload() {
    return new JobPayload(
        "com.example.MyService", "process", "(Ljava/lang/String;)V", true, List.of("hello"), null);
  }
}
