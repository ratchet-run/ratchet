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
package run.ratchet.ri.core.internal;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.RatchetOptions;
import run.ratchet.ri.core.DefaultPollingStrategyProvider;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobClaimStore;

/** A real poller with one available slot, so a tick must reach the store unless claims stopped. */
public final class PollerFixture {
  public final Poller poller;
  private final JobClaimStore store;

  public PollerFixture(DrainController drain) {
    this(drain, mock(JobClaimStore.class));
  }

  PollerFixture(DrainController drain, JobClaimStore store) {
    this.store = store;
    var pools = mock(PoolRegistry.class);
    when(pools.hasPool(anyString())).thenReturn(true);
    when(pools.availableCapacitiesByPool(JobExecutionType.SINGLE))
        .thenReturn(Map.of(ExecutorTargets.PLATFORM, 1));
    poller =
        new Poller(
            store,
            new JobTransaction(),
            null,
            mock(JobExecutionCoordinator.class),
            () -> "node",
            pools,
            drain,
            mock(PollerScheduler.class),
            RatchetOptions.defaults(),
            null,
            null,
            false,
            new DefaultPollingStrategyProvider(),
            null,
            1,
            null);
  }

  public void assertClaims(int count) {
    poller.tick();
    verify(store, times(count)).claimNextBatchOptimized(any(), anyInt(), anyString(), any(), any());
  }
}
