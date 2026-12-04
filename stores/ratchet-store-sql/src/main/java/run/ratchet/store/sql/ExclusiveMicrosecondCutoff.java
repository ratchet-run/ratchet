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
package run.ratchet.store.sql;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/** Binds an exclusive Instant cutoff against SQL columns with six fractional digits. */
public record ExclusiveMicrosecondCutoff(Instant cutoff) {

  /** Bind the floor so the driver never rounds the cutoff or carries it into the next second. */
  public Instant floor() {
    return cutoff == null ? null : cutoff.truncatedTo(ChronoUnit.MICROS);
  }

  /** JDBC value for native timestamp comparisons. */
  public Timestamp timestamp() {
    return cutoff == null ? null : Timestamp.from(floor());
  }

  /**
   * Include the floored microsecond only when the cutoff falls between representable timestamps.
   */
  public String operator() {
    return cutoff != null && cutoff.getNano() % 1_000 != 0 ? "<=" : "<";
  }
}
