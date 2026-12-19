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

import java.util.Objects;
import run.ratchet.api.Nullable;

/**
 * Whether this node has a class and method that a stored job names. The failure says why it cannot
 * be used and is null only when the target is present.
 */
public record TargetLookup(Status status, @Nullable Throwable failure) {
  public TargetLookup {
    Objects.requireNonNull(status);
    if ((status == Status.PRESENT) != (failure == null)) {
      throw new IllegalArgumentException("Only a present target has no failure");
    }
  }

  public enum Status {
    PRESENT,
    MISSING_CLASS,
    MISSING_METHOD,
    REFUSED,
    BROKEN
  }

  public boolean missing() {
    return status == Status.MISSING_CLASS || status == Status.MISSING_METHOD;
  }
}
