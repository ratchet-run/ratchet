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
  void tagsUseRootLocaleTrimAndKeepExistingEmptyAndOverwidthValues() {
    assertNull(KeyRule.TAG.normalize(null));
    assertEquals("", KeyRule.TAG.normalize("  "));
    assertEquals("\u3000i\u0307e\u0301\u3000", KeyRule.TAG.normalize(" \u3000İE\u0301\u3000 "));
    String longTag = "t".repeat(65);
    assertEquals(longTag, KeyRule.TAG.normalize(longTag));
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
}
