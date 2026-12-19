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
package run.ratchet.testsuite.recurring;

import jakarta.enterprise.context.ApplicationScoped;
import run.ratchet.api.JobContext;
import run.ratchet.api.Recurring;

/** Two overloads with the same default id. An application with this bean must not start. */
@ApplicationScoped
public class DuplicateRecurringJobs {
  @Recurring(cron = "0 0 0 1 1 ?")
  public void run() {}

  @Recurring(cron = "0 0 0 1 2 ?")
  public void run(JobContext context) {}
}
