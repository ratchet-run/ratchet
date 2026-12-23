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
package run.ratchet.quarkus.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.quarkus.runtime.StartupEvent;
import jakarta.annotation.Priority;
import jakarta.enterprise.event.Observes;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import run.ratchet.ri.cdi.RatchetLifecycle;

class RatchetStartupTriggerTest {
  @Test
  void startupEventStartsTheEngineAtDefaultPriority() throws Exception {
    var observer =
        RatchetStartupTrigger.class.getDeclaredMethod("onStart", StartupEvent.class)
            .getParameters()[0];
    assertTrue(observer.isAnnotationPresent(Observes.class));
    assertNull(observer.getAnnotation(Priority.class));
    var calls = new ArrayList<String>();
    var trigger = new RatchetStartupTrigger();
    trigger.lifecycle =
        new RatchetLifecycle() {
          @Override
          public void start() {
            calls.add("start");
          }

          @Override
          public void onShutdown() {
            calls.add("shutdown");
          }
        };
    trigger.onStart(new StartupEvent());
    assertEquals(List.of("start"), calls);
  }
}
