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
package run.ratchet.ri.cdi;

/** Controls the Ratchet engine in a CDI application. Ratchet normally starts and stops itself. */
public interface RatchetLifecycle {

  /**
   * Starts the engine synchronously on the caller's thread and suspends the caller's transaction
   * until startup finishes. Repeated calls are safe. If startup fails, Ratchet records the failure
   * and rethrows it to every later caller.
   *
   * <p>Call this method when Ratchet cannot start on its own, for example in an EAR on Open Liberty
   * or an EAR without a web module on Payara. Call it from the {@code @PostConstruct} method of a
   * {@code @Startup @Singleton} bean or from an {@code @Initialized(ApplicationScoped.class)}
   * observer in a web module.
   */
  void start();

  /** Drains running jobs, stops timers and releases lifecycle hooks. Repeated calls are safe. */
  void onShutdown();
}
