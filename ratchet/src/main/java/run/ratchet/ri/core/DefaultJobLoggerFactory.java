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
package run.ratchet.ri.core;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Clock;
import java.util.Objects;
import org.jboss.logging.Logger;
import run.ratchet.api.RatchetOptions.MaintenanceOptions;
import run.ratchet.spi.JobLogger;
import run.ratchet.spi.JobLoggerContext;
import run.ratchet.spi.JobLoggerFactory;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.entity.JobLogEntity.LogLevel;
import run.ratchet.store.spi.JobAuditStore;

/** Creates job loggers for workers and callbacks. */
@ApplicationScoped
public class DefaultJobLoggerFactory implements JobLoggerFactory {
  private final Clock clock;
  private volatile JobLogBuffer buffer;

  protected DefaultJobLoggerFactory() {
    clock = null;
  }

  @Inject
  public DefaultJobLoggerFactory(Clock clock) {
    this.clock = Objects.requireNonNull(clock);
  }

  public JobLogBuffer configure(
      MaintenanceOptions options,
      JobAuditStore store,
      BatchCompletionTransaction transactions,
      MetricsCollector metrics) {
    if (getClass() != DefaultJobLoggerFactory.class || !options.logSaveEnabled()) return null;
    if (store == null) {
      Logger.getLogger(DefaultJobLoggerFactory.class)
          .warn("Job log saving is disabled because the store has no JobAuditStore");
      return null;
    }
    buffer =
        new JobLogBuffer(
            store, transactions, metrics, LogLevel.valueOf(options.logMinLevel()), clock);
    return buffer;
  }

  @Override
  public JobLogger create(JobLoggerContext context) {
    return new JBossLoggingJobLogger(context.jobId(), buffer, context.encryptedPayload());
  }
}
