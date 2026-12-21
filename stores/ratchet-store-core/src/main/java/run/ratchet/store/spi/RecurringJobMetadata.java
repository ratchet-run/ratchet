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

import java.time.Instant;
import java.util.UUID;
import run.ratchet.api.Incubating;

/** Recurring master columns readable without decoding the payload or callbacks. */
@Incubating
public record RecurringJobMetadata(
    UUID id,
    String businessKey,
    boolean paused,
    int priority,
    int maxRetries,
    String resourceName,
    Instant createdAt,
    Instant nextFire,
    String callerPrincipal) {
  public static RecurringJobMetadata of(RecurringJobDefinition definition) {
    return new RecurringJobMetadata(
        definition.id(),
        definition.businessKey(),
        definition.paused(),
        definition.priority(),
        definition.maxRetries(),
        definition.resourceName(),
        definition.createdAt(),
        definition.nextFire(),
        definition.callerPrincipal());
  }
}
