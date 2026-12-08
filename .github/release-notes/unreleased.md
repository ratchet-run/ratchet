## SQL store integration

The MySQL, PostgreSQL, Oracle and SQL Server stores now depend on `run.ratchet:ratchet-store-sql`. Maven resolves it transitively. Applications that assemble their runtime classpath manually must include its JAR at the same version as the dialect store.

The shared SQL module now owns the following helpers from `ratchet-store-core`:

- From `run.ratchet.store.util`: `ArchiveParameterBinder`, `ArchiveQuerySupport`, `ArchiveRowMapper`, `IsolationCheck`, `JobClaimSqlSupport`, `SqlEventOutbox`, `SqlIdempotencyKeys`, `SqlJobCompletion`, and `SqlResourcePermitSweep`.
- From `run.ratchet.store.context`: `AbstractJobRowMapper` and `AbstractSqlStoreContext`.
- From `run.ratchet.store.query`: `RecurringSqlQuery`.

The helpers moved to `run.ratchet.store.sql`, which only the four bundled dialect modules can access through JPMS. Applications that used the old classes must remove those dependencies and recompile. Custom store implementations should use the store SPI contracts.

The four dialect-specific store interfaces have been replaced by `run.ratchet.store.sql.api.SqlJobStore`. Update injection points and variable declarations to the shared interface and recompile factory callers. Each dialect's existing public `*JobStoreFactory.create` now returns `SqlJobStore`. On the module path, the dialect modules transitively require `run.ratchet.store.sql`, which exports `run.ratchet.store.sql.api`.

Package exactly one SQL dialect per deployment, including all libraries visible to the application server class loader. Remove the extra dialect if startup reports multiple providers. MongoDB applications that use their own store are unaffected.

SQL store native queries supply Hibernate with Ratchet's query spaces. When Ratchet shares your application's persistence unit, Hibernate can preserve unrelated second-level cache regions and defer pending changes that do not overlap the declared spaces. The checkpoint claim fence and operations that clear the persistence context retain their existing flush behavior.

## Resource permit SPI

Ratchet removed the job-wide release methods `ResourcePermitStore.releaseAllPermits(UUID)` and `ResourcePermitService.releaseAll(UUID)`. Custom stores should remove the obsolete override. Code that releases a permit must identify its owning attempt. Use `ResourcePermitStore.releasePermit(resource, jobId, claimSeq)` at the store boundary or `ResourcePermitService.release(resource, jobId, claimSeq)` at the engine boundary. An earlier attempt may still be running and hold its own permit.
