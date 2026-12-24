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

import java.io.Serial;
import run.ratchet.api.Nullable;

/** Grants ownership of fresh finalization before shutdown closes admission. */
final class FinalizationAdmission {
  static final Permit UNRESTRICTED = new Permit(null);

  private boolean closed;
  private int admitted;

  synchronized @Nullable Permit enter() {
    if (closed) return null;
    admitted++;
    return new Permit(this);
  }

  /** Marks body entry at the same boundary used to close admission before shutdown reset. */
  synchronized void startBody(Runnable markStarted) {
    if (closed) throw new FinalizationClosed();
    markStarted.run();
  }

  synchronized boolean isOpen() {
    return !closed;
  }

  synchronized int close() {
    closed = true;
    return admitted;
  }

  private synchronized void leave() {
    admitted--;
  }

  static final class FinalizationClosed extends RuntimeException {
    @Serial private static final long serialVersionUID = 1L;
  }

  static final class Permit implements AutoCloseable {
    private @Nullable FinalizationAdmission owner;

    private Permit(@Nullable FinalizationAdmission owner) {
      this.owner = owner;
    }

    @Override
    public void close() {
      if (owner != null) {
        owner.leave();
        owner = null;
      }
    }
  }
}
