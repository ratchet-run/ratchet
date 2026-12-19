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
package run.ratchet.store.spi;

import java.util.Objects;
import java.util.UUID;
import run.ratchet.api.Incubating;

/** A due master that this node could not decode, so it was left unclaimed and unchanged. */
@Incubating
public record UnreadableRecurringJob(UUID id, String businessKey, RuntimeException cause) {
  public UnreadableRecurringJob {
    Objects.requireNonNull(id, "id");
    Objects.requireNonNull(cause, "cause");
  }
}
