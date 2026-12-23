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
   * Decodes one schedule. If decoding fails, {@link #unreadableCause} throws an outage or returns
   * the cause for {@link Undecodable}. Only then does the store read the plain columns separately.
   * If that read fails, its exception carries the decode failure as a suppressed exception.
   */
  static StoredRecurringJob read(
      Supplier<RecurringJobDefinition> decode,
      Supplier<RecurringJobMetadata> metadata,
      UnaryOperator<RuntimeException> rankSurfaces) {
    try {
      return new Decoded(decode.get());
    } catch (RuntimeException failure) {
      RuntimeException cause = unreadableCause(failure, rankSurfaces);
      try {
        return new Undecodable(metadata.get(), cause);
      } catch (RuntimeException metadataFailure) {
        metadataFailure.addSuppressed(cause);
        throw metadataFailure;
      }
    }
  }

  /**
   * Applies the rule that {@link #read} and the recurring claim share. Unless the first failure is
   * a removed key or damaged ciphertext, {@code rankSurfaces} checks the other protected values and
   * keeps the worst failure with {@link StoredDataFailure#worse}.
   *
   * <p>Only an outage fails the read because it says nothing about one schedule. Any other failure,
   * even one caused by a bug, marks only that schedule as unreadable. The engine logs each one at
   * ERROR.
   *
   * @return the ranked failure that makes the schedule unreadable
   * @throws RuntimeException if the ranked failure is a store or key service outage
   */
  static RuntimeException unreadableCause(
      RuntimeException failure, UnaryOperator<RuntimeException> rankSurfaces) {
    if (StoredDataFailure.needsOtherFields(failure)
        || StoredDataFailure.classify(failure) == StoredDataFailure.OTHER) {
      failure = rankSurfaces.apply(failure);
    }
    if (StoredDataFailure.classify(failure) == StoredDataFailure.OUTAGE) throw failure;
    return failure;
  }
}
