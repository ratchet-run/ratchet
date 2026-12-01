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

import java.util.HexFormat;
import java.util.Objects;
import java.util.regex.Pattern;
import run.ratchet.spi.internal.StringKeyNormalizer;

/**
 * Value type wrapping the stable, unique identifier for a scheduler node at the cluster-coordinator
 * boundary. Coordinators consume the underlying string from {@code NodeIdentityProvider} and
 * convert it with {@link #fromProviderId(String)} so wakeup notifications carry source identity for
 * self-suppression and observability.
 *
 * <p>The wire value must match {@link #ALLOWED_PATTERN}: ASCII letters, digits, and the punctuation
 * set {@code _ . - :}. A hostname, UUID or unbracketed IPv6 literal such as {@code fe80::1} already
 * fits this alphabet. Provider IDs containing other characters, including IPv6 zone identifiers,
 * are encoded before use in wakeup envelopes or JMS selectors.
 *
 * @since 0.1
 */
@Incubating
public record NodeIdentity(String value) {

  /**
   * Character classes accepted in a node identity. The dot and dash are escaped inside the
   * character class for clarity even though only the dash is strictly required.
   */
  public static final Pattern ALLOWED_PATTERN = Pattern.compile("^[A-Za-z0-9_.\\-:]+$");

  private static final String ENCODED_PREFIX = ":u:";

  /**
   * Converts a scheduler node ID to its selector-safe representation for cluster wakeups. IDs
   * already in the wire alphabet pass through unless they start with the reserved {@code :u:}
   * prefix. Provider IDs must be free of ISO control characters. Other IDs use that prefix followed
   * by four lowercase hex digits per UTF-16 code unit. Use the constructor directly for an identity
   * that was already encoded on the wire.
   *
   * @param providerId the scheduler node ID returned by its provider
   * @return the source identity for wakeups
   */
  public static NodeIdentity fromProviderId(String providerId) {
    KeyRule.NODE_ID.rejectControls(providerId);
    String id = StringKeyNormalizer.required(providerId, "node identity");
    if (!id.startsWith(ENCODED_PREFIX) && ALLOWED_PATTERN.matcher(id).matches()) {
      return new NodeIdentity(id);
    }
    var encoded = new StringBuilder(ENCODED_PREFIX);
    for (int i = 0; i < id.length(); i++) {
      encoded.append(HexFormat.of().toHexDigits(id.charAt(i)));
    }
    return new NodeIdentity(encoded.toString());
  }

  public NodeIdentity {
    Objects.requireNonNull(value, "value");
    value = StringKeyNormalizer.required(value, "node identity");
    if (!ALLOWED_PATTERN.matcher(value).matches()) {
      throw new IllegalArgumentException(
          "node identity '" + value + "' contains characters outside " + ALLOWED_PATTERN.pattern());
    }
  }
}
