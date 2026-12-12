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
package run.ratchet.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class KeyRuleTest {
  @ParameterizedTest
  @EnumSource(
      value = KeyRule.class,
      names = {"BUSINESS_KEY", "IDEMPOTENCY_KEY", "RESOURCE_NAME", "PARTITION_SET_KEY"})
  void printableAsciiKeysPreserveCaseAndApplyWidthAfterTrim(KeyRule rule) {
    String maximum = "A".repeat(rule.maxLength());
    assertEquals(maximum, rule.normalize(" " + maximum + " "));
    assertEquals("Ab C~", rule.normalize(" Ab C~ "));
    assertThrows(IllegalArgumentException.class, () -> rule.normalize(maximum + "B"));
    assertThrows(IllegalArgumentException.class, () -> rule.normalize("A\u007fB"));
    assertThrows(IllegalArgumentException.class, () -> rule.normalize("\u3000A"));
  }

  @Test
  void optionalAsciiKeysRetainTheirOriginalOrderOfBlankAndTrimChecks() {
    for (var rule :
        new KeyRule[] {KeyRule.BUSINESS_KEY, KeyRule.IDEMPOTENCY_KEY, KeyRule.RESOURCE_NAME}) {
      assertNull(rule.normalize(null));
      assertNull(rule.normalize(" "));
      assertNull(rule.normalize("\u3000"));
      assertNull(rule.normalize("\0"));
    }
    String controlThenUnicodeSpace = "\0\u3000";
    assertNull(KeyRule.IDEMPOTENCY_KEY.normalize(controlThenUnicodeSpace));
    assertThrows(
        IllegalArgumentException.class,
        () -> KeyRule.BUSINESS_KEY.normalize(controlThenUnicodeSpace));
    assertThrows(
        IllegalArgumentException.class,
        () -> KeyRule.RESOURCE_NAME.normalize(controlThenUnicodeSpace));
    assertThrows(
        IllegalArgumentException.class,
        () -> KeyRule.PARTITION_SET_KEY.normalize(controlThenUnicodeSpace));
    assertThrows(IllegalArgumentException.class, () -> KeyRule.PARTITION_SET_KEY.normalize(null));
  }

  @Test
  void tagsStripUnicodeWhitespaceAndValidateNewWrites() {
    assertNull(KeyRule.TAG.normalize(null));
    assertEquals("", KeyRule.TAG.normalize("   "));
    assertEquals("i\u0307e\u0301", KeyRule.TAG.normalize(" \u3000İE\u0301\u3000 "));
    assertEquals("\u00a0gpu\u00a0", KeyRule.TAG.normalize("\u00a0GPU\u00a0"));
    assertEquals("t".repeat(64), KeyRule.TAG.normalize("t".repeat(64)));
    assertThrows(IllegalArgumentException.class, () -> KeyRule.TAG.normalize(" \u3000 "));
    assertThrows(IllegalArgumentException.class, () -> KeyRule.TAG.normalize("İ".repeat(33)));
    assertThrows(IllegalArgumentException.class, () -> KeyRule.TAG.normalize("\u001bGPU\u001b"));
    assertEquals("gpu", KeyRule.TAG.normalizeForLookup("\u001b\u3000GPU\u3000\u001b"));
    assertEquals("", KeyRule.TAG.normalizeForLookup(" "));
    assertThrows(IllegalArgumentException.class, () -> KeyRule.TAG.normalizeForLookup("\u3000"));
  }

  @ParameterizedTest
  @EnumSource(
      value = KeyRule.class,
      names = {"NODE_ID", "LOCK_NAME", "SIGNAL_KEY", "EXECUTION_TARGET"})
  void requiredUnicodeKeysStripWithoutChangingInteriorCharacters(KeyRule rule) {
    assertEquals("Ab É", rule.normalize("\u3000Ab É\u3000"));
    assertEquals("Ab\tÉ", rule.normalizeForLookup("\u3000Ab\tÉ\u3000"));
    assertThrows(IllegalArgumentException.class, () -> rule.normalize(null));
    assertThrows(IllegalArgumentException.class, () -> rule.normalize("\u3000"));
  }

  @ParameterizedTest
  @EnumSource(
      value = KeyRule.class,
      names = {"NODE_ID", "LOCK_NAME", "SIGNAL_KEY", "EXECUTION_TARGET"})
  void newUnicodeKeysRejectControlsWhileHistoricalLookupsRetainThem(KeyRule rule) {
    for (String key :
        new String[] {"\tPadded", "Inner\tTab", "Final\r", "Delete\u007f", "C1\u0085"}) {
      assertThrows(IllegalArgumentException.class, () -> rule.normalize(key));
      assertEquals(key.strip(), rule.normalizeForLookup(key));
    }
    assertEquals("Ready-É", rule.normalize("\u3000Ready-É\u3000"));
    assertThrows(IllegalArgumentException.class, () -> rule.normalizeForLookup("  "));
  }

  @Test
  void historicalLookupsPreserveNonportableKeysAndRestrictiveBlankFilters() {
    String old = "Ü".repeat(256);
    for (var rule :
        new KeyRule[] {
          KeyRule.BUSINESS_KEY,
          KeyRule.IDEMPOTENCY_KEY,
          KeyRule.RESOURCE_NAME,
          KeyRule.PARTITION_SET_KEY
        }) {
      assertEquals(old, rule.normalizeForLookup(" " + old + " "));
      assertEquals(" ", rule.normalizeForLookup(" "));
      assertNull(rule.normalizeForLookup(null));
    }
    assertEquals(old, KeyRule.NODE_ID.normalizeForLookup(old));
    assertEquals("gpu", KeyRule.TAG.normalizeForLookup(" GPU "));
  }

  @Test
  void optionalNodeLookupDistinguishesAbsenceFromABlankKey() {
    assertNull(KeyRule.NODE_ID.normalizeOptionalForLookup(null));
    assertEquals("older\tid", KeyRule.NODE_ID.normalizeOptionalForLookup("  older\tid  "));
    assertThrows(
        IllegalArgumentException.class, () -> KeyRule.NODE_ID.normalizeOptionalForLookup("  "));
  }

  @Test
  void signalWidthCountsStrippedUtf16UnitsOnlyForNewWaits() {
    String maximum = "😀".repeat(127) + "x";
    String historical = "😀".repeat(128);
    assertEquals(maximum, KeyRule.SIGNAL_KEY.normalize("\u3000" + maximum + "\u3000"));
    assertThrows(IllegalArgumentException.class, () -> KeyRule.SIGNAL_KEY.normalize(historical));
    assertEquals(historical, KeyRule.SIGNAL_KEY.normalizeForLookup(historical));
  }

  @Test
  void nodeAndLockWidthsCountUtf16Units() {
    String maximum = "😀".repeat(32);
    assertEquals(maximum, KeyRule.NODE_ID.normalize(" " + maximum + " "));
    assertThrows(IllegalArgumentException.class, () -> KeyRule.NODE_ID.normalize(maximum + "A"));
    String lock = "😀".repeat(64);
    assertEquals(lock, KeyRule.LOCK_NAME.normalize("\u3000" + lock + "\u3000"));
    assertThrows(IllegalArgumentException.class, () -> KeyRule.LOCK_NAME.normalize(lock + "x"));
    assertEquals(lock + "x", KeyRule.LOCK_NAME.normalizeForLookup(lock + "x"));
  }

  @Test
  void targetWidthCountsStrippedUtf16UnitsAndLookupRetainsOlderLongNames() {
    String maximum = "😀".repeat(32);
    String historical = maximum + "x";
    assertEquals(maximum, KeyRule.EXECUTION_TARGET.normalize("\u3000" + maximum + "\u3000"));
    assertThrows(
        IllegalArgumentException.class, () -> KeyRule.EXECUTION_TARGET.normalize(historical));
    assertThrows(
        IllegalArgumentException.class, () -> KeyRule.EXECUTION_TARGET.normalize("x".repeat(65)));
    assertEquals(historical, KeyRule.EXECUTION_TARGET.normalizeForLookup(historical));
  }

  @Test
  void idempotencyKeyIsTrimmed() {
    assertEquals("batch-42", KeyRule.IDEMPOTENCY_KEY.normalize("  batch-42 "));
  }

  @Test
  void nullOrBlankIdempotencyKeyIsAbsent() {
    assertNull(KeyRule.IDEMPOTENCY_KEY.normalize(null));
    assertNull(KeyRule.IDEMPOTENCY_KEY.normalize(""));
    assertNull(KeyRule.IDEMPOTENCY_KEY.normalize(" \t\n"));
  }

  @Test
  void idempotencyKeyThatTrimsToNothingIsAbsent() {
    // Not blank by isBlank(), but trim() strips every character below U+0021.
    assertNull(KeyRule.IDEMPOTENCY_KEY.normalize("\u0000"));
    assertNull(KeyRule.IDEMPOTENCY_KEY.normalize(" \u0001\u001f "));
    // Blank by isBlank(), but trim() leaves it in place.
    assertNull(KeyRule.IDEMPOTENCY_KEY.normalize("\u2003"));
  }

  @Test
  void idempotencyKeyAccepts36CharactersAfterTrimming() {
    String key = "k".repeat(36);
    assertEquals(key, KeyRule.IDEMPOTENCY_KEY.normalize(" " + key + " "));
  }

  @Test
  void idempotencyKeyRejects37CharactersWithExistingMessage() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> KeyRule.IDEMPOTENCY_KEY.normalize(" " + "k".repeat(37) + " "));
    assertEquals("Idempotency key must be at most 36 characters, got 37", exception.getMessage());
  }

  @Test
  void idempotencyKeyAcceptsPrintableAscii() {
    assertEquals("a b~!", KeyRule.IDEMPOTENCY_KEY.normalize(" a b~! "));
  }

  @ParameterizedTest
  @ValueSource(strings = {"invoice-😀", "café", "key\u007f", "a\u0001b", "a b"})
  void idempotencyKeyRejectsCharactersOutsidePrintableAscii(String key) {
    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, () -> KeyRule.IDEMPOTENCY_KEY.normalize(key));
    assertEquals(
        "Idempotency key must contain only printable ASCII characters (U+0020-U+007E)",
        exception.getMessage());
  }

  @Test
  void resourceNameIsTrimmedAndNullOrBlankIsAbsent() {
    assertEquals("gpu", KeyRule.RESOURCE_NAME.normalize("  gpu \t"));
    assertNull(KeyRule.RESOURCE_NAME.normalize(null));
    assertNull(KeyRule.RESOURCE_NAME.normalize(" \t"));
    // Not blank by isBlank(), but trim() strips every character below U+0021.
    assertNull(KeyRule.RESOURCE_NAME.normalize("\u0000"));
  }

  @Test
  void resourceNameMayBeOneHundredPrintableAsciiCharacters() {
    String longest = "r".repeat(100);
    assertEquals(longest, KeyRule.RESOURCE_NAME.normalize(longest));
    assertEquals("a b~!", KeyRule.RESOURCE_NAME.normalize("a b~!"));
  }

  @Test
  void resourceNameLongerThanOneHundredCharactersIsRejected() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class, () -> KeyRule.RESOURCE_NAME.normalize("r".repeat(101)));
    assertEquals("Resource name must be at most 100 characters, got 101", exception.getMessage());
  }

  @Test
  void resourceNameOutsidePrintableAsciiIsRejected() {
    for (String name : new String[] {"gpü", "gpu\u0001pool", "gpu-😀"}) {
      IllegalArgumentException exception =
          assertThrows(IllegalArgumentException.class, () -> KeyRule.RESOURCE_NAME.normalize(name));
      assertEquals(
          "Resource name must contain only printable ASCII characters (U+0020-U+007E)",
          exception.getMessage());
    }
  }
}
