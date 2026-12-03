## SQL store integration

The MySQL, PostgreSQL, Oracle and SQL Server stores now depend on `run.ratchet:ratchet-store-sql`. Maven resolves it transitively. Applications that assemble their runtime classpath manually must include its JAR at the same version as the dialect store.

The classes `SqlJobCompletion`, `SqlEventOutbox`, `SqlIdempotencyKeys` and `IsolationCheck` have moved from `run.ratchet.store.util` in `ratchet-store-core` to `run.ratchet.store.sql` in the new module. Code compiled against their old names must be updated and recompiled. The new package is internal and its JPMS export is limited to the four bundled dialects. Custom store implementations should implement the relevant store SPI contracts directly.

SQL store native queries supply Hibernate with Ratchet's query spaces. When Ratchet shares your application's persistence unit, Hibernate can preserve unrelated second-level cache regions and defer pending changes that do not overlap the declared spaces. The checkpoint claim fence and operations that clear the persistence context retain their existing flush behavior.
