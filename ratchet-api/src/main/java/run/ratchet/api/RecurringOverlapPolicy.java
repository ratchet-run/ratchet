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
package run.ratchet.api;

/**
 * Decides what happens when a recurring schedule is due while an earlier run of it is still active.
 *
 * <p>A run is active until its job is {@link JobStatus#SUCCEEDED}, {@link JobStatus#FAILED} or
 * {@link JobStatus#CANCELED}. A job that waits for a worker, a retry or a resource is active, and
 * so is a paused job.
 */
public enum RecurringOverlapPolicy {
  /** Start the due run anyway. Runs of the schedule can overlap. */
  ALLOW,

  /**
   * Do not start the due run. Nothing makes up for it. The schedule waits for its next fire time.
   */
  SKIP
}
