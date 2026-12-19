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
package run.ratchet.micronaut.internal.tx;

import io.micronaut.core.annotation.Creator;
import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import java.time.Clock;
import run.ratchet.micronaut.internal.RatchetTransactionBoundary;
import run.ratchet.ri.core.internal.JobArchivePass;
import run.ratchet.ri.core.internal.SingletonLeaseService;
import run.ratchet.store.spi.ArchiveStore;

/**
 * Micronaut proxy carrier for {@link JobArchivePass}; see {@link RatchetTransactionBoundary} and
 * the package documentation for why.
 */
@Transactional(TxType.NOT_SUPPORTED)
public class MicronautJobArchivePass extends JobArchivePass {
  @Creator
  public MicronautJobArchivePass() {
    super();
  }

  public MicronautJobArchivePass(
      ArchiveStore archiveStore, SingletonLeaseService singletonLeaseService, Clock clock) {
    super(archiveStore, singletonLeaseService, clock);
  }
}
