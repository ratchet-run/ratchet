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

import java.util.List;
import java.util.Objects;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.util.StoredDataFailure;

/** A job read that returns a decode failure as a value. */
public sealed interface StoredJob permits StoredJob.Decoded, StoredJob.Undecodable {
  JobMetadata metadata();

  List<String> tags();

  record Decoded(JobEntity job) implements StoredJob {
    public Decoded {
      Objects.requireNonNull(job);
    }

    @Override
    public JobMetadata metadata() {
      return job;
    }

    @Override
    public List<String> tags() {
      return job.getTags() == null ? List.of() : job.getTags();
    }
  }

  /**
   * The metadata is never a JobEntity. {@link StoredDataFailure#classify} classifies the cause as
   * UNREADABLE or NEWER_ENVELOPE.
   */
  record Undecodable(JobMetadata metadata, List<String> tags, RuntimeException cause)
      implements StoredJob {
    public Undecodable {
      Objects.requireNonNull(metadata);
      if (metadata instanceof JobEntity)
        throw new IllegalArgumentException("Expected a metadata copy");
      tags = List.copyOf(tags);
      Objects.requireNonNull(cause);
    }
  }
}
