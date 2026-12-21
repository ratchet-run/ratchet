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
package run.ratchet.store.mysql;

import jakarta.persistence.EntityManager;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jboss.logging.Logger;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.ConstraintDetector;
import run.ratchet.store.sql.AbstractSqlStoreContext;

final class MysqlStoreContext extends AbstractSqlStoreContext {

  private static final Logger log = Logger.getLogger(MysqlStoreContext.class);
  private final boolean snapshotIsolationHint;
  private final AtomicBoolean warned = new AtomicBoolean();
  private final MysqlConstraintDetector constraintDetector = new MysqlConstraintDetector();

  MysqlStoreContext(EntityManager em, MetricsCollector metricsCollector) {
    this(em, metricsCollector, 15);
  }

  MysqlStoreContext(
      EntityManager em, MetricsCollector metricsCollector, int priorityBoostIntervalMinutes) {
    this(em, metricsCollector, priorityBoostIntervalMinutes, false);
  }

  MysqlStoreContext(
      EntityManager em,
      MetricsCollector metricsCollector,
      int priorityBoostIntervalMinutes,
      boolean snapshotIsolationHint) {
    super(em, metricsCollector, priorityBoostIntervalMinutes);
    this.snapshotIsolationHint = snapshotIsolationHint;
  }

  @Override
  protected RuntimeException additionalTranslation(String operation, RuntimeException e) {
    if (snapshotIsolationHint
        && MysqlSnapshotIsolation.isUnknownVariable(e)
        && warned.compareAndSet(false, true)) {
      log.warnf(
          """
          MariaDB rejected Ratchet's innodb_snapshot_isolation statement hint with error 1193 \
          during %s. A server without that variable ran a Ratchet statement, for example an \
          older replica or a server behind a proxy. Upgrade that server, or set \
          ratchet.mariadb.snapshot-isolation-hint=false.\
          """,
          operation);
    }
    return super.additionalTranslation(operation, e);
  }

  @Override
  protected String dialectMetric() {
    return "mysql";
  }

  @Override
  protected String dialectLabel() {
    return "MySQL";
  }

  @Override
  public ConstraintDetector constraintDetector() {
    return constraintDetector;
  }
}
