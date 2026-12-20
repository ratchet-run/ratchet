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
package example.recurring;

import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.Recurring;
import run.ratchet.api.ResourceLimit;
import run.ratchet.spi.SchedulerLifecycleHook;

/**
 * Beans that nothing injects, in a package that Ratchet's build step does not mark unremovable. Do
 * not inject them in a test: that would keep them in the application.
 */
public final class ExternalJobs {
  public static final String ENABLED = "ratchet.test.external-recurring";

  private static final Set<String> EXECUTED = ConcurrentHashMap.newKeySet();

  private ExternalJobs() {}

  public static Set<String> executed() {
    return Set.copyOf(EXECUTED);
  }

  @IfBuildProperty(name = ENABLED, stringValue = "true")
  @ApplicationScoped
  public static class ClassJobs {
    @Recurring(id = "it-external-class", cron = "0/1 * * * * ?")
    public void run() {
      EXECUTED.add("class");
    }
  }

  @IfBuildProperty(name = ENABLED, stringValue = "true")
  @ApplicationScoped
  public static class ResourceJobs {
    @Recurring(id = "it-external-resource", cron = "0/1 * * * * ?", resource = "it-external")
    public void run() {
      EXECUTED.add("resource");
    }
  }

  @IfBuildProperty(name = ENABLED, stringValue = "true")
  @ApplicationScoped
  public static class ResourceLimitHook implements SchedulerLifecycleHook {
    @Inject JobSchedulerService scheduler;

    @Override
    public void beforeStart() {
      scheduler.setResourceLimit(ResourceLimit.of("it-external", 1));
    }
  }

  public interface AbstractContract {
    @Recurring(id = "it-external-abstract", cron = "0/1 * * * * ?")
    void run();
  }

  @IfBuildProperty(name = ENABLED, stringValue = "true")
  @ApplicationScoped
  public static class AbstractContractJobs implements AbstractContract {
    @Override
    public void run() {
      EXECUTED.add("abstract");
    }
  }

  public interface DefaultContract {
    @Recurring(id = "it-external-default", cron = "0/1 * * * * ?")
    default void run() {
      EXECUTED.add("default");
    }
  }

  @IfBuildProperty(name = ENABLED, stringValue = "true")
  @ApplicationScoped
  public static class DefaultContractJobs implements DefaultContract {}

  @IfBuildProperty(name = ENABLED, stringValue = "true")
  @ApplicationScoped
  public static class ReplacedJobs {
    @Recurring(id = "it-external-replaced", cron = "0/1 * * * * ?")
    public void run() {
      EXECUTED.add("replaced");
    }
  }

  @IfBuildProperty(name = ENABLED, stringValue = "true")
  @Alternative
  @Priority(Interceptor.Priority.APPLICATION)
  @ApplicationScoped
  public static class ReplacementJobs extends ReplacedJobs {
    @Override
    public void run() {
      EXECUTED.add("replacement");
    }
  }
}
