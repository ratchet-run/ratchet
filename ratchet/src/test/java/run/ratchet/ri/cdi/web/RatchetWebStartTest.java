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

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.CDI;
import jakarta.servlet.ServletContainerInitializer;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletContextEvent;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;
import run.ratchet.ri.cdi.internal.RatchetAutoStart;

class RatchetWebStartTest {
  private final ServletContext context = mock(ServletContext.class);
  private final ServletContextEvent event = new ServletContextEvent(context);
  private final RatchetWebStartListener listener = new RatchetWebStartListener();

  @Test
  void serviceRegistersListenerWhenCdiApiIsAvailable() {
    assertTrue(
        ServiceLoader.load(ServletContainerInitializer.class).stream()
            .anyMatch(service -> service.type() == RatchetWebStartInitializer.class));
    new RatchetWebStartInitializer().onStartup(null, context);
    verify(context).addListener(RatchetWebStartListener.class);
  }

  @Test
  void initializerLoadsWithoutCdiAndRegistersNothing() throws Exception {
    Class<?> initializer = RatchetWebStartInitializer.class;
    URL classes = initializer.getProtectionDomain().getCodeSource().getLocation();
    try (var loader =
        new URLClassLoader(new URL[] {classes}, initializer.getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("jakarta.enterprise.")) throw new ClassNotFoundException(name);
            if (name.equals(initializer.getName())) return findClass(name);
            return super.loadClass(name, resolve);
          }
        }) {
      var type =
          loader.loadClass(initializer.getName()).asSubclass(ServletContainerInitializer.class);
      assertSame(loader, type.getClassLoader());
      type.getConstructor().newInstance().onStartup(null, context);
    }
    verifyNoInteractions(context);
  }

  @Test
  void noContainerIsHarmless() {
    listener.contextInitialized(event);
    verifyNoInteractions(context);
  }

  @Test
  void destructionWithoutAContainerIsHarmless() {
    listener.contextDestroyed(event);
    verifyNoInteractions(context);
  }

  private RatchetWebStartListener listenerWith(CDI<Object> cdi) {
    return new RatchetWebStartListener() {
      @Override
      CDI<Object> current() {
        return cdi;
      }
    };
  }

  @Test
  @SuppressWarnings("unchecked")
  void excludedTriggerIsIgnored() {
    CDI<Object> cdi = mock(CDI.class);
    Instance<RatchetAutoStart> trigger = mock(Instance.class);
    when(cdi.select(RatchetAutoStart.class)).thenReturn(trigger);
    listenerWith(cdi).contextInitialized(event);
    verify(trigger).isResolvable();
    verifyNoMoreInteractions(trigger);
  }

  @Test
  @SuppressWarnings("unchecked")
  void destructionIgnoresAnExcludedTrigger() {
    CDI<Object> cdi = mock(CDI.class);
    Instance<RatchetAutoStart> trigger = mock(Instance.class);
    when(cdi.select(RatchetAutoStart.class)).thenReturn(trigger);
    listenerWith(cdi).contextDestroyed(event);
    verify(trigger).isResolvable();
    verifyNoMoreInteractions(trigger);
  }

  @Test
  @SuppressWarnings("unchecked")
  void destructionToleratesCdiShuttingDownDuringLookup() {
    CDI<Object> cdi = mock(CDI.class);
    Instance<RatchetAutoStart> trigger = mock(Instance.class);
    when(cdi.select(RatchetAutoStart.class)).thenReturn(trigger);
    when(trigger.isResolvable()).thenReturn(true);
    when(trigger.get()).thenThrow(new IllegalStateException("CDI unavailable"));
    listenerWith(cdi).contextDestroyed(event);
    verify(trigger).get();
  }

  @Test
  @SuppressWarnings("unchecked")
  void startFailurePropagatesAndDestructionStopsRatchet() {
    CDI<Object> cdi = mock(CDI.class);
    Instance<RatchetAutoStart> trigger = mock(Instance.class);
    var starter = mock(RatchetAutoStart.class);
    when(cdi.select(RatchetAutoStart.class)).thenReturn(trigger);
    when(trigger.isResolvable()).thenReturn(true);
    when(trigger.get()).thenReturn(starter);
    var failure = new IllegalStateException("schema");
    doThrow(failure).when(starter).start();
    var web = listenerWith(cdi);
    assertSame(
        failure, assertThrows(IllegalStateException.class, () -> web.contextInitialized(event)));
    web.contextDestroyed(event);
    verify(cdi, times(2)).select(RatchetAutoStart.class);
    verify(starter).start();
    verify(starter).stop();
    verifyNoMoreInteractions(starter, cdi);
    verifyNoInteractions(context);
  }

  @Test
  @SuppressWarnings("unchecked")
  void stopFailurePropagates() {
    CDI<Object> cdi = mock(CDI.class);
    Instance<RatchetAutoStart> trigger = mock(Instance.class);
    var starter = mock(RatchetAutoStart.class);
    when(cdi.select(RatchetAutoStart.class)).thenReturn(trigger);
    when(trigger.isResolvable()).thenReturn(true);
    when(trigger.get()).thenReturn(starter);
    var failure = new IllegalStateException("shutdown failed");
    doThrow(failure).when(starter).stop();
    var web = listenerWith(cdi);
    assertSame(
        failure, assertThrows(IllegalStateException.class, () -> web.contextDestroyed(event)));
  }
}
