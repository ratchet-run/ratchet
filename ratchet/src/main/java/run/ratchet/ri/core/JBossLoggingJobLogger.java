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

import java.util.UUID;
import org.jboss.logging.Logger;
import run.ratchet.spi.JobLogger;
import run.ratchet.store.entity.JobLogEntity.LogLevel;

/** A per-job logger. Only Ratchet's factory supplies the optional buffer. */
public class JBossLoggingJobLogger implements JobLogger {
  private static final Logger log = Logger.getLogger(JBossLoggingJobLogger.class);
  private final UUID jobId;
  private final JobLogBuffer buffer;
  private final boolean encrypted;

  public JBossLoggingJobLogger(UUID jobId) {
    this(jobId, null, false);
  }

  JBossLoggingJobLogger(UUID jobId, JobLogBuffer buffer, boolean encrypted) {
    this.jobId = jobId;
    this.buffer = buffer;
    this.encrypted = encrypted;
  }

  private boolean saves(LogLevel level) {
    return buffer != null && buffer.accepts(level);
  }

  private void write(LogLevel level, String message) {
    try {
      log.logf(Logger.Level.valueOf(level.name()), "[Job %s] %s", jobId, message);
    } catch (Throwable ignored) { // A logging backend cannot fail the job.
    }
    if (buffer != null) buffer.offer(jobId, level, String.valueOf(message), encrypted);
  }

  @Override
  public void trace(String message) {
    write(LogLevel.TRACE, message);
  }

  @Override
  public boolean isTraceEnabled() {
    return saves(LogLevel.TRACE) || log.isEnabled(Logger.Level.TRACE);
  }

  @Override
  public void debug(String message) {
    write(LogLevel.DEBUG, message);
  }

  @Override
  public boolean isDebugEnabled() {
    return saves(LogLevel.DEBUG) || log.isEnabled(Logger.Level.DEBUG);
  }

  @Override
  public void info(String message) {
    write(LogLevel.INFO, message);
  }

  @Override
  public boolean isInfoEnabled() {
    return saves(LogLevel.INFO) || log.isEnabled(Logger.Level.INFO);
  }

  @Override
  public void warn(String message) {
    write(LogLevel.WARN, message);
  }

  @Override
  public boolean isWarnEnabled() {
    return saves(LogLevel.WARN) || log.isEnabled(Logger.Level.WARN);
  }

  @Override
  public void error(String message) {
    write(LogLevel.ERROR, message);
  }

  @Override
  public boolean isErrorEnabled() {
    return saves(LogLevel.ERROR) || log.isEnabled(Logger.Level.ERROR);
  }
}
