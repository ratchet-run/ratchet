## SQL store integration

The MySQL, PostgreSQL, Oracle and SQL Server stores now depend on `run.ratchet:ratchet-store-sql`. Maven resolves it transitively. Applications that assemble their runtime classpath manually must include its JAR at the same version as the dialect store.

The classes `SqlJobCompletion`, `SqlEventOutbox` and `IsolationCheck` have moved from `run.ratchet.store.util` in `ratchet-store-core` to `run.ratchet.store.sql` in the new module. Code compiled against their old names must be updated and recompiled. The new package is internal and its JPMS export is limited to the four bundled dialects. Custom store implementations should implement the relevant store SPI contracts directly.

SQL store native queries now declare Ratchet's tables to Hibernate. When Ratchet shares your application's persistence unit, store statements no longer invalidate unrelated second-level cache regions. Unrelated pending changes alone no longer trigger an automatic flush before a native statement and can flush at commit as usual.
