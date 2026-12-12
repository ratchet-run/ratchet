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
package run.ratchet.ri.cdi.internal;

import jakarta.enterprise.concurrent.ManagedExecutorService;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Specializes;
import jakarta.inject.Inject;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.TimeUnit;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import run.ratchet.api.RatchetOptions;
import run.ratchet.testsuite.lifecycle.WorkerManagedUndeployFixture.ObservedTask;

/** Supplies the stock context wrapper with a listener-enabled job submission boundary. */
@ApplicationScoped
@Specializes
public class ObservedManagedExecutorProvider extends DefaultExecutorProvider {
  protected ObservedManagedExecutorProvider() {}

  @Inject
  public ObservedManagedExecutorProvider(RatchetOptions options) {
    super(options);
  }

  @Override
  InitialContext newInitialContext() {
    try {
      return new ObservationContext();
    } catch (NamingException e) {
      throw new IllegalStateException("Could not open the test naming context", e);
    }
  }

  public static final class ObservationContext extends InitialContext {
    public ObservationContext() throws NamingException {}

    @Override
    public Object lookup(String name) throws NamingException {
      Object resource = super.lookup(name);
      if (JOB_EXECUTOR_JNDI.equals(name)) {
        return new ObservedExecutor((ManagedExecutorService) resource);
      }
      return resource;
    }
  }

  public static final class ObservedExecutor extends AbstractExecutorService {
    private final ManagedExecutorService raw;

    public ObservedExecutor(ManagedExecutorService raw) {
      this.raw = raw;
    }

    @Override
    public void execute(Runnable task) {
      raw.submit(new ObservedTask(task));
    }

    @Override
    public void shutdown() {
      raw.shutdown();
    }

    @Override
    public List<Runnable> shutdownNow() {
      return raw.shutdownNow();
    }

    @Override
    public boolean isShutdown() {
      return raw.isShutdown();
    }

    @Override
    public boolean isTerminated() {
      return raw.isTerminated();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
      return raw.awaitTermination(timeout, unit);
    }
  }
}
