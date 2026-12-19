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
package run.ratchet.testsuite.app;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.interceptor.Interceptor;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import run.ratchet.api.Recurring;

/** Beans whose {@code @Recurring} methods come from an interface or from a replaced superclass. */
public final class InterfaceRecurringJobs {
  private static final Set<String> EXECUTED = ConcurrentHashMap.newKeySet();

  private InterfaceRecurringJobs() {}

  public static Set<String> executed() {
    return Set.copyOf(EXECUTED);
  }

  public interface AbstractContract {
    @Recurring(id = "test-interface-abstract", cron = "*/2 * * * * ?")
    void run();
  }

  @ApplicationScoped
  public static class AbstractContractBean implements AbstractContract {
    @Override
    public void run() {
      EXECUTED.add("abstract");
    }
  }

  public interface DefaultContract {
    @Recurring(id = "test-interface-default", cron = "*/2 * * * * ?")
    default void run() {
      EXECUTED.add("default");
    }
  }

  @ApplicationScoped
  public static class DefaultContractBean implements DefaultContract {}

  @ApplicationScoped
  public static class ReplacedBean {
    @Recurring(id = "test-replaced", cron = "*/2 * * * * ?")
    public void run() {
      EXECUTED.add("replaced");
    }
  }

  @Alternative
  @Priority(Interceptor.Priority.APPLICATION)
  @ApplicationScoped
  public static class ReplacementBean extends ReplacedBean {
    @Override
    public void run() {
      EXECUTED.add("replacement");
    }
  }
}
