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
package run.ratchet.testsuite.util;

import jakarta.annotation.Priority;
import jakarta.decorator.Decorator;
import jakarta.decorator.Delegate;
import jakarta.inject.Inject;
import jakarta.interceptor.Interceptor;
import java.util.Optional;
import run.ratchet.store.spi.JobStore;

/**
 * The extension hides optional bean types from CDI, but the underlying store still implements those
 * interfaces. Hide them from the worker's direct capability lookup in this deployment too.
 */
@Decorator
@Priority(Interceptor.Priority.APPLICATION)
public abstract class CoreOnlyStoreDecorator implements JobStore {
  @Inject @Delegate JobStore delegate;

  @Override
  public <T> Optional<T> capability(Class<T> type) {
    return Optional.empty();
  }
}
