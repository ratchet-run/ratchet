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
import jakarta.enterprise.inject.spi.BeanManager;
import jakarta.inject.Inject;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.Recurring;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.spi.SchedulerLifecycleHook;
import run.ratchet.store.spi.RatchetEntityManagerProvider;

@ApplicationScoped
public class StartupJobs implements SchedulerLifecycleHook {
  public static final String SCHEDULE = "startup-recurring";
  // Both WARs see the same class in EAR/lib, even if each starts its own CDI context.
  private static final AtomicInteger starts = new AtomicInteger();

  private final String instanceId = UUID.randomUUID().toString();

  @Inject private BeanManager beans;
  @Inject private JobSchedulerService jobs;
  @Inject private NodeIdentityProvider node;

  @Override
  public void afterStart() {
    starts.incrementAndGet();
  }

  public String instanceId() {
    return instanceId;
  }

  public static String businessKey(String nodeId, int module) {
    return module == 0 ? nodeId : nodeId + "-" + module;
  }

  public String submit(int module) {
    jobs.enqueue(StartupJobs::submitted)
        .withBusinessKey(businessKey(node.getNodeId(), module))
        .submit();
    var provider = beans.resolve(beans.getBeans(RatchetEntityManagerProvider.class));
    return provider.getBeanClass().getName() + " " + starts.get();
  }

  public static void submitted() {
    // The client checks the committed terminal status.
  }

  @Recurring(id = SCHEDULE, cron = "*/2 * * * * ?")
  public void recurring() {
    // The client joins the successful execution to its recurring master.
  }
}
