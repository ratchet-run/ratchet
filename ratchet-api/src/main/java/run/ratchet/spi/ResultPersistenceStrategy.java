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
package run.ratchet.spi;

import java.util.UUID;
import run.ratchet.api.Incubating;
import run.ratchet.api.exception.RatchetTransientStoreException;

/**
 * Serializes job return values before they are stored on the job row.
 *
 * <p>Implementations that replace an oversized value with metadata should return {@link
 * SerializedJobResult#truncated(String)}. This lets value-based workflow conditions distinguish
 * state metadata from user JSON without relying on marker-shaped fields that user results may also
 * contain.
 *
 * @since 0.1
 */
@Incubating
public interface ResultPersistenceStrategy {

  /**
   * Serializes a completed job result.
   *
   * @param jobId job whose result is being persisted
   * @param result returned value; may be {@code null}
   * @return serialized representation; never {@code null}
   * @throws RatchetTransientStoreException if a store that this strategy needs is away. Ratchet
   *     then calls the strategy again without running the job body again, until the strategy
   *     answers, the claim of the job is gone or the node stops. The hard timeout does not stop
   *     these calls, unless it ends the attempt before Ratchet starts to save the result. Ratchet
   *     also repeats the call when the encryption key service is away, or when the job was
   *     encrypted by a newer version of Ratchet that this node cannot read. Any other exception
   *     fails the attempt. For a {@code @TransactionalJob}, every exception rolls the transaction
   *     back, and the body can run again.
   * @apiNote Returning {@code null} violates the SPI contract and will fail callers that persist
   *     the returned value without another null check.
   */
  SerializedJobResult serialize(UUID jobId, Object result);
}
