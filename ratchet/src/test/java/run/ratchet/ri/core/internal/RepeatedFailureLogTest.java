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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.jboss.logging.Logger;
import org.junit.jupiter.api.Test;

class RepeatedFailureLogTest {

  private static final String MESSAGE = "failed";

  private final Logger logger = mock(Logger.class);
  private final AtomicLong nanos = new AtomicLong(Long.MAX_VALUE - 5);
  private final RepeatedFailureLog failures = new RepeatedFailureLog(logger, nanos::get);
  private final Throwable failure = new NoClassDefFoundError("fake");

  @Test
  void repeatedFailureIsAnErrorOnlyOnceEveryTenMinutes() {
    failures.failed(MESSAGE, failure);
    nanos.addAndGet(TimeUnit.MINUTES.toNanos(10) - 1);
    failures.failed(MESSAGE, failure);

    verify(logger).error(MESSAGE, failure);
    verify(logger).debug(MESSAGE, failure);
    verifyNoMoreInteractions(logger);

    nanos.incrementAndGet();
    failures.failed(MESSAGE, failure);

    verify(logger, times(2)).error(MESSAGE, failure);
  }

  @Test
  void differentFailureIsAnError() {
    var other = new IllegalStateException("fake");

    failures.failed(MESSAGE, failure);
    failures.failed(MESSAGE, other);

    verify(logger).error(MESSAGE, failure);
    verify(logger).error(MESSAGE, other);
  }

  @Test
  void firstFailureAfterASuccessIsAnError() {
    failures.failed(MESSAGE, failure);
    failures.succeeded();
    failures.failed(MESSAGE, failure);

    verify(logger, times(2)).error(MESSAGE, failure);
  }
}
