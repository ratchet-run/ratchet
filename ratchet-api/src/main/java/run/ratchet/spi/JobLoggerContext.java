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

import java.util.Map;
import java.util.UUID;
import run.ratchet.api.Incubating;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobType;

/**
 * Metadata available when creating a per-job logger.
 *
 * @param encryptedPayload true if the job payload is encrypted. The default logger also encrypts
 *     stored messages and diagnostic context for these jobs.
 */
@Incubating
public record JobLoggerContext(
    UUID jobId,
    JobType jobType,
    JobPriority priority,
    String nodeId,
    String createdBy,
    Map<String, String> params,
    boolean encryptedPayload) {

  public JobLoggerContext {
    params = params == null ? Map.of() : Map.copyOf(params);
  }
}
