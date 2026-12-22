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
package run.ratchet.ri.cdi.web;

import jakarta.enterprise.inject.spi.CDI;
import jakarta.servlet.ServletContextEvent;
import jakarta.servlet.ServletContextListener;
import run.ratchet.ri.cdi.internal.RatchetAutoStart;

/** Starts Ratchet with the web module's component environment. CDI owns shutdown. */
public class RatchetWebStartListener implements ServletContextListener {
  CDI<Object> current() {
    return CDI.current();
  }

  @Override
  public void contextInitialized(ServletContextEvent event) {
    CDI<Object> cdi;
    try {
      cdi = current();
    } catch (IllegalStateException unavailable) {
      return;
    }
    var trigger = cdi.select(RatchetAutoStart.class);
    if (trigger.isResolvable()) trigger.get().start();
  }
}
