## SQL store integration

The MySQL, PostgreSQL, Oracle and SQL Server stores now depend on `run.ratchet:ratchet-store-sql`. Maven resolves it transitively. Applications that assemble their runtime classpath manually must include its JAR at the same version as the dialect store.

The classes `SqlJobCompletion`, `SqlEventOutbox`, `SqlIdempotencyKeys` and `IsolationCheck` have moved from `run.ratchet.store.util` in `ratchet-store-core` to `run.ratchet.store.sql` in the new module. Code compiled against their old names must be updated and recompiled. The new package is internal and its JPMS export is limited to the four bundled dialects. Custom store implementations should implement the relevant store SPI contracts directly.

The four dialect-specific store interfaces have been replaced by `run.ratchet.store.sql.api.SqlJobStore`. Update injection points and variable declarations to the shared interface and recompile factory callers. Each dialect's existing public `*JobStoreFactory.create` now returns `SqlJobStore`. On the module path, the dialect modules transitively require `run.ratchet.store.sql`, which exports `run.ratchet.store.sql.api`.

Package exactly one SQL dialect per deployment, including all libraries visible to the application server class loader. Remove the extra dialect if startup reports multiple providers. MongoDB applications that use their own store are unaffected.

SQL store native queries supply Hibernate with Ratchet's query spaces. When Ratchet shares your application's persistence unit, Hibernate can preserve unrelated second-level cache regions and defer pending changes that do not overlap the declared spaces. The checkpoint claim fence and operations that clear the persistence context retain their existing flush behavior.

## Resource permit SPI

Ratchet removed the job-wide release methods `ResourcePermitStore.releaseAllPermits(UUID)` and `ResourcePermitService.releaseAll(UUID)`. Custom stores should remove the obsolete override. Code that releases a permit must identify its owning attempt. Use `ResourcePermitStore.releasePermit(resource, jobId, claimSeq)` at the store boundary or `ResourcePermitService.release(resource, jobId, claimSeq)` at the engine boundary. An earlier attempt may still be running and hold its own permit.
