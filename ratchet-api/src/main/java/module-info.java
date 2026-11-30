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
/**
 * Public API and SPI for Ratchet, the portable Jakarta EE-aligned job scheduler.
 *
 * <p>Many types in {@code run.ratchet.spi} are marked {@link
 * run.ratchet.api.Incubating @Incubating} — their method signatures and contracts may evolve
 * between minor releases. Module-path exports are an access-control mechanism, not a stability
 * promise. Treat {@code @Incubating} types as semver-exempt.
 *
 * <p>Ratchet runtime, store, metrics, and TCK artifacts also provide explicit module descriptors.
 * Classpath consumers see no change.
 */
module run.ratchet.api {
  // jakarta.cdi is `requires transitive` because Ratchet's API surface includes CDI annotations
  // (`@CircuitBreakerProtected` and the `@InterceptorBinding`-based binding type) that consumer
  // modules must be able to reference. Module-path consumers using ratchet-api inherit
  // jakarta.cdi automatically; classpath consumers see no change.
  requires transitive jakarta.cdi;

  // jakarta.interceptor is needed by `@CircuitBreakerProtected` (the @InterceptorBinding meta-
  // annotation). Not transitive — consumers using @CircuitBreakerProtected as a marker only need
  // ratchet-api on the module path, not interceptor itself.
  requires jakarta.interceptor;

  // Required transitively by jakarta.interceptor's own module-info; declared explicitly so the
  // resolver can satisfy interceptor when ratchet-api is the root module.
  requires jakarta.annotation;

  // java.util.logging is used by RatchetConfigKey to WARN on invalid values before falling back
  // to defaults. JUL is chosen over SLF4J/JBoss Logging to keep ratchet-api dependency-free.
  requires java.logging;
  requires java.naming;

  exports run.ratchet.api;
  exports run.ratchet.api.event;
  exports run.ratchet.api.exception;
  // run.ratchet.api.internal is framework-internal. The qualified export limits visibility to
  // the Ratchet reference implementation, which needs to read JobBuilder state and bootstrap
  // the typed configuration chain. The Spring Boot adapter is a named automatic module and uses
  // RatchetConfigKeys to translate Spring configuration. Coordinator-common shares the managed
  // thread factory resolver. Applications must not depend on these types.
  exports run.ratchet.api.internal to
      run.ratchet.ri,
      run.ratchet.coordinator.common,
      run.ratchet.spring.boot.autoconfigure,
      run.ratchet.store.core,
      run.ratchet.store.mongodb;

  // Key validation is shared by the RI and the bundled store implementations.
  exports run.ratchet.spi.internal to
      run.ratchet.ri,
      run.ratchet.store.core,
      run.ratchet.store.mongodb,
      run.ratchet.store.mysql,
      run.ratchet.store.oracle,
      run.ratchet.store.postgresql,
      run.ratchet.store.sqlserver;
  // run.ratchet.spi is open to all module-path consumers. Every type in this package carries
  // @Incubating, which is the stability contract — method signatures and contracts may change
  // between minor releases without a semver major bump. The qualified allowlist was removed
  // because it blocked third-party store, retry-policy, and metrics implementations from
  // compiling against the module path, contradicting the spec-candidacy posture.
  // Classpath consumers are unaffected either way.
  exports run.ratchet.spi;
}
