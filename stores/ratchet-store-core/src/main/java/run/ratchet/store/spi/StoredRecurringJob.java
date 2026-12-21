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
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import run.ratchet.api.Incubating;
import run.ratchet.store.util.StoredDataFailure;

/** A recurring master read that returns a decode failure as a value. */
@Incubating
public sealed interface StoredRecurringJob
    permits StoredRecurringJob.Decoded, StoredRecurringJob.Undecodable {
  RecurringJobMetadata metadata();

  /**
   * A schedule whose stored values this node can read. Its definition always has a payload. The
   * claim can still set it aside for a reason outside its stored values, such as an encrypted
   * schedule on a node without encryption.
   *
   * @throws IllegalArgumentException when the definition has no payload. Such a schedule has
   *     nothing to fire, so {@link #read} and the recurring claim treat it as damaged data.
   */
  record Decoded(RecurringJobDefinition definition) implements StoredRecurringJob {
    public Decoded {
      Objects.requireNonNull(definition);
      if (definition.payload() == null) {
        throw new IllegalArgumentException("The payload is null");
      }
    }

    @Override
    public RecurringJobMetadata metadata() {
      return RecurringJobMetadata.of(definition);
    }
  }

  record Undecodable(RecurringJobMetadata metadata, RuntimeException cause)
      implements StoredRecurringJob {
    public Undecodable {
      Objects.requireNonNull(metadata);
      Objects.requireNonNull(cause);
    }
  }

  /**
   * Reads the plain columns separately only when the schedule cannot be decoded.
   *
   * <p>When the decode failure is an outage, a newer envelope or damaged data ({@link
   * StoredDataFailure#needsOtherFields}), {@code rankSurfaces} reads the other protected values of
   * the schedule and returns the worst failure ({@link StoredDataFailure#worse}). A removed key or
   * damaged ciphertext then marks the schedule whichever value was read first, and an outage is
   * thrown only when nothing ranks worse.
   */
  static StoredRecurringJob read(
      Supplier<RecurringJobDefinition> decode,
      Supplier<RecurringJobMetadata> metadata,
      UnaryOperator<RuntimeException> rankSurfaces) {
    try {
      return new Decoded(decode.get());
    } catch (RuntimeException failure) {
      if (StoredDataFailure.needsOtherFields(failure)) {
        failure = rankSurfaces.apply(failure);
      }
      StoredDataFailure kind = StoredDataFailure.classify(failure);
      if (kind != StoredDataFailure.UNREADABLE && kind != StoredDataFailure.NEWER_ENVELOPE)
        throw failure;
      try {
        return new Undecodable(metadata.get(), failure);
      } catch (RuntimeException metadataFailure) {
        metadataFailure.addSuppressed(failure);
        throw metadataFailure;
      }
    }
  }
}
