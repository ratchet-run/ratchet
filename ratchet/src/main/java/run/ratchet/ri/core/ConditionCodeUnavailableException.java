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
package run.ratchet.ri.core;

import run.ratchet.api.Nullable;

/** This node cannot load the code that it needs to decide a workflow branch. */
public final class ConditionCodeUnavailableException extends IllegalStateException {
  private final @Nullable String missingCode;

  /** The message is stored and published, and an error of the application can carry its data. */
  public ConditionCodeUnavailableException(Throwable failure, boolean missing) {
    super(missing ? failure.getMessage() : failure.getClass().getName(), failure);
    missingCode = missing ? failure.getMessage() : null;
  }

  /** Returns what is missing when another node may have it, otherwise null. */
  public @Nullable String missingCode() {
    return missingCode;
  }
}
