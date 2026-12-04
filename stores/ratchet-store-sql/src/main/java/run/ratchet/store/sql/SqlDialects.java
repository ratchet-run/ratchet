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
package run.ratchet.store.sql;

import java.util.ServiceLoader;

/** Resolves providers in the deployment's class loader before the store performs database work. */
public final class SqlDialects {
  private SqlDialects() {}

  public static SqlDialectProvider requireSingle(Class<?> anchor) {
    var context = Thread.currentThread().getContextClassLoader();
    var layer = anchor.getModule().getLayer();
    // A public factory can be called from a child ModuleLayer without changing the caller's
    // context loader. That loader cannot enumerate the child's installed service providers.
    var services =
        layer != null && !visibleFrom(anchor, context)
            ? ServiceLoader.load(layer, SqlDialectProvider.class)
            : ServiceLoader.load(
                SqlDialectProvider.class, context == null ? anchor.getClassLoader() : context);
    var providers = services.stream().toList();
    if (providers.size() != 1)
      throw new IllegalStateException(
          "Ratchet requires exactly one SQL dialect; found "
              + providers.stream().map(p -> p.type().getName()).sorted().toList());
    return providers.get(0).get();
  }

  private static boolean visibleFrom(Class<?> anchor, ClassLoader loader) {
    if (loader == null) return false;
    try {
      return Class.forName(anchor.getName(), false, loader) == anchor;
    } catch (ClassNotFoundException absent) {
      return false;
    }
  }
}
