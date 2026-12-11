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
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;

final class StateFlusherMocks {
  private StateFlusherMocks() {}

  static JobStateFlusher mockStateFlusher() {
    var flusher = mock(JobStateFlusher.class);
    lenient()
        .when(flusher.removalFor(any(FlushableState.class)))
        .thenAnswer(
            invocation -> {
              FlushableState writer = invocation.getArgument(0);
              return (Runnable) () -> flusher.remove(writer);
            });
    return flusher;
  }
}
