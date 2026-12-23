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
package run.ratchet.testsuite.startup;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.UUID;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.SchedulerLifecycleHook;
import run.ratchet.store.migration.SchemaInitializationException;

@ApplicationScoped
public class FailingStartHook implements SchedulerLifecycleHook {
  @Inject private NodeIdentityProvider node;

  @Override
  public void beforeStart() {
    // Ordinary hook exceptions only warn. Give each fatal exception its own identifier so two
    // attempts cannot look like two callers receiving the same recorded failure.
    throw new SchemaInitializationException(marker(node.getNodeId()) + UUID.randomUUID());
  }

  static String marker(String nodeId) {
    return "fatal-start-" + nodeId + "-";
  }
}
