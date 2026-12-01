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
module run.ratchet.store.sql {
  requires transitive run.ratchet.store.core;
  requires jakarta.annotation;
  requires jakarta.cdi;
  requires jakarta.inject;
  requires jakarta.transaction;
  requires jakarta.persistence;
  requires java.sql;
  requires org.jboss.logging;

  exports run.ratchet.store.sql.api;

  // CDI implementations instantiate and proxy these beans from their own module.
  opens run.ratchet.store.sql.api;

  uses run.ratchet.store.sql.SqlDialectProvider;

  exports run.ratchet.store.sql to
      run.ratchet.store.mysql,
      run.ratchet.store.postgresql,
      run.ratchet.store.oracle,
      run.ratchet.store.sqlserver;
}
