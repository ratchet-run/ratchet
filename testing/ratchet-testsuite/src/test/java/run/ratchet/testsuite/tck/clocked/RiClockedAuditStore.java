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
package run.ratchet.testsuite.tck.clocked;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.Dependent;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;
import run.ratchet.tck.store.clocked.ClockedAuditStore;
import run.ratchet.tck.store.clocked.InMemoryJobStore;

/** Selects the clocked job history across the RI archive's bean libraries. */
@Dependent
@Alternative
@Priority(Interceptor.Priority.APPLICATION + 100)
public class RiClockedAuditStore extends ClockedAuditStore {
  @Inject
  public RiClockedAuditStore(InMemoryJobStore jobs) {
    super(jobs);
  }
}
