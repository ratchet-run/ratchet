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
package run.ratchet.coordinator.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import run.ratchet.api.JobPriority;
import run.ratchet.api.NodeIdentity;
import run.ratchet.coordinator.common.internal.NotifyPayloadCodec;
import run.ratchet.spi.JobWakeupHint;

class NotifyPayloadCodecTest {

  private final NotifyPayloadCodec codec = new NotifyPayloadCodec();

  @ParameterizedTest
  @EnumSource(JobPriority.class)
  void roundTripPreservesAllJobPriorityValues(JobPriority priority) {
    NodeIdentity node = new NodeIdentity("10.0.1.42:31415:abcd");
    String json = codec.encode(NotifyPayload.current(node, priority));

    NotifyPayload decoded = codec.decode(json);

    assertEquals(NotifyPayloadCodec.CURRENT_VERSION, decoded.version());
    assertEquals(node, decoded.node());
    assertEquals(priority, decoded.priority());
    assertNull(decoded.executionTarget());
  }

  @Test
  void acceptsWakeupFromOldProviderWhoseIdContainedATab() {
    String wireId = ":u:006f006c00640009006f0077006e00650072";
    String json =
        """
        {"v":2,"node":"%s","prio":"HIGH","target":"old"}
        """
            .formatted(wireId);

    var received = codec.decode(json);
    assertEquals(wireId, received.node().value());
    assertEquals(JobPriority.HIGH, received.priority());
    assertEquals("old", received.executionTarget());
  }

  @Test
  void roundTripPreservesExecutionTarget() {
    NodeIdentity node = new NodeIdentity("nodeA");
    String json = codec.encode(NotifyPayload.current(node, JobPriority.HIGH, "virtual"));

    NotifyPayload decoded = codec.decode(json);

    assertEquals("virtual", decoded.executionTarget());
    assertEquals(node, decoded.node());
    assertEquals(JobPriority.HIGH, decoded.priority());
  }

  @Test
  void receivesOverwidthTargetFromVersionTwoEnvelope() {
    String target = "😀".repeat(32) + "x";
    String json = "{\"v\":2,\"node\":\"nodeA\",\"prio\":\"HIGH\",\"target\":\"" + target + "\"}";
    NotifyPayload decoded = codec.decode(json);
    var hint = new JobWakeupHint(decoded.priority(), decoded.node(), decoded.executionTarget());
    assertEquals(target, hint.executionTarget());
    assertEquals(target, codec.decode(codec.encode(decoded)).executionTarget());
  }

  @Test
  void receivesLegacyTargetFromVersionTwoEnvelope() {
    String json = "{\"v\":2,\"node\":\"nodeA\",\"prio\":\"HIGH\",\"target\":\"Ops\\tQueue\"}";
    NotifyPayload decoded = codec.decode(json);
    var hint = new JobWakeupHint(decoded.priority(), decoded.node(), decoded.executionTarget());
    assertEquals("Ops\tQueue", hint.executionTarget());
  }

  @Test
  void nullExecutionTargetIsOmittedFromEncodedEnvelope() {
    String json = codec.encode(NotifyPayload.current(new NodeIdentity("nodeA"), JobPriority.HIGH));

    assertFalse(json.contains("\"target\""), json);
  }

  @Test
  void encodedEnvelopeContainsExpectedFieldsWithoutCorrelationId() {
    String json = codec.encode(NotifyPayload.current(new NodeIdentity("nodeA"), JobPriority.HIGH));

    assertTrue(json.contains("\"v\":2"), json);
    assertTrue(json.contains("\"node\":\"nodeA\""), json);
    assertTrue(json.contains("\"prio\":\"HIGH\""), json);
    assertFalse(json.contains("\"cid\""), json);
  }

  @Test
  void encodedEnvelopeStaysSmallEnoughForTransportPayloadCaps() {
    String json =
        codec.encode(
            NotifyPayload.current(
                new NodeIdentity("hostname-with-some-length:7777:0123456789abcdef"),
                JobPriority.NORMAL,
                "virtual"));

    assertTrue(
        json.getBytes().length < 200,
        () -> "envelope unexpectedly large (" + json.length() + " bytes): " + json);
  }

  @Test
  void unknownEnvelopeVersionRejected() {
    String v99 = "{\"v\":99,\"node\":\"x\",\"prio\":\"HIGH\"}";
    DecodeException ex = assertThrows(DecodeException.class, () -> codec.decode(v99));
    assertTrue(ex.getMessage().contains("version 99"), ex.getMessage());
  }

  @Test
  void unknownPriorityStringRejected() {
    String json = "{\"v\":2,\"node\":\"x\",\"prio\":\"BANANA\"}";
    DecodeException ex = assertThrows(DecodeException.class, () -> codec.decode(json));
    assertTrue(ex.getMessage().contains("BANANA"), ex.getMessage());
  }

  @Test
  void blankNodeIdentityRejected() {
    String json = "{\"v\":2,\"node\":\"\",\"prio\":\"HIGH\"}";
    assertThrows(DecodeException.class, () -> codec.decode(json));
  }

  @Test
  void missingFieldsRejected() {
    assertThrows(DecodeException.class, () -> codec.decode("{\"v\":2,\"prio\":\"HIGH\"}"));
    assertThrows(DecodeException.class, () -> codec.decode("{\"v\":2,\"node\":\"x\"}"));
    assertThrows(DecodeException.class, () -> codec.decode("{\"node\":\"x\",\"prio\":\"HIGH\"}"));
  }

  @Test
  void malformedJsonRejected() {
    assertThrows(DecodeException.class, () -> codec.decode("not json"));
    assertThrows(DecodeException.class, () -> codec.decode("{"));
    assertThrows(DecodeException.class, () -> codec.decode(""));
    assertThrows(DecodeException.class, () -> codec.decode(null));
  }

  @Test
  void wrongFieldTypesRejected() {
    assertThrows(
        DecodeException.class,
        () -> codec.decode("{\"v\":\"2\",\"node\":\"x\",\"prio\":\"HIGH\"}"));
    assertThrows(
        DecodeException.class, () -> codec.decode("{\"v\":2,\"node\":42,\"prio\":\"HIGH\"}"));
    assertThrows(
        DecodeException.class,
        () -> codec.decode("{\"v\":2,\"node\":\"x\",\"prio\":\"HIGH\",\"target\":42}"));
    assertThrows(DecodeException.class, () -> codec.decode("[\"not\",\"an\",\"object\"]"));
  }

  @Test
  void unknownFieldsAreIgnoredForForwardCompat() {
    String json =
        "{\"v\":2,\"node\":\"x\",\"prio\":\"NORMAL\",\"futureField\":\"someValue\","
            + "\"anotherFutureField\":42}";

    NotifyPayload decoded = codec.decode(json);

    assertNotNull(decoded);
    assertEquals("x", decoded.node().value());
    assertEquals(JobPriority.NORMAL, decoded.priority());
    assertNull(decoded.executionTarget());
  }
}
