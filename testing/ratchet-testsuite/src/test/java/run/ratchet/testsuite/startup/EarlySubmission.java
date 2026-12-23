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
import jakarta.enterprise.context.Initialized;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.spi.CDI;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptionsFactory;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.testsuite.app.TestRuntimeConfig;

@ApplicationScoped
public class EarlySubmission {
  static final String ARGUMENT = "private-startup-argument";

  @Produces
  @ApplicationScoped
  public RatchetOptions options() {
    return RatchetOptionsFactory.builderFromEnvironment(new TestRuntimeConfig())
        .encryption(encryption -> encryption.enabled(true))
        .build();
  }

  // Default priority in WEB-INF/classes runs before the web listener on GlassFish and Payara.
  void submit(
      @Observes @Initialized(ApplicationScoped.class) Object event,
      JobSchedulerService jobs,
      NodeIdentityProvider node) {
    String argument = ARGUMENT + "-" + node.getNodeId();
    jobs.enqueue(() -> verify(argument)).withBusinessKey(node.getNodeId()).submit();
  }

  public static void verify(String argument) {
    String node = CDI.current().select(NodeIdentityProvider.class).get().getNodeId();
    if (!(ARGUMENT + "-" + node).equals(argument)) {
      throw new IllegalStateException("The worker did not receive the original argument");
    }
  }
}
