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
package run.ratchet.store.query.internal;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** SQL Server property value parameters decoded with CONVERT(NVARCHAR(MAX), ?). */
public final class SqlserverPropertyValue {
  private SqlserverPropertyValue() {}

  /**
   * Returns little-endian UTF-16 code units so the driver's string mode cannot change the value.
   */
  public static byte[] parameter(String value) {
    if (value == null) {
      return null;
    }
    ByteBuffer bytes = ByteBuffer.allocate(value.length() * Character.BYTES);
    bytes.order(ByteOrder.LITTLE_ENDIAN).asCharBuffer().put(value);
    return bytes.array();
  }
}
