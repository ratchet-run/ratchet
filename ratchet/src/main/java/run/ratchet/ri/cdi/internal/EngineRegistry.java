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

import java.util.HashMap;
import java.util.Map;
import run.ratchet.ri.cdi.internal.EngineSlot.Status;

/** Shares an engine only when the containers share both this class loader and an application. */
final class EngineRegistry {
  private static final Map<String, EngineSlot> slots = new HashMap<>();

  private EngineRegistry() {}

  record Claim(EngineSlot slot, boolean owner) {}

  static synchronized Claim claim(String appName) {
    if (appName == null) return new Claim(new EngineSlot(null), true);
    EngineSlot current = slots.get(appName);
    if (current != null && current.status() != Status.RELEASED) {
      return new Claim(current, false);
    }
    EngineSlot slot = new EngineSlot(appName);
    slots.put(appName, slot);
    return new Claim(slot, true);
  }

  static synchronized void release(EngineSlot slot) {
    if (slot.status() == Status.RELEASED) slots.remove(slot.appName, slot);
  }
}
