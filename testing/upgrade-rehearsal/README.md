# Previous-release upgrade rehearsal

Run one isolated rehearsal per store before a storage-contract release. This independent Spring Boot consumer compiles the same job class against the published 0.6.1 artifacts and the candidate's artifacts in separate JVMs. It starts with claiming drained, seeds data through Ratchet, and checks the original durable IDs before resuming work. Keep the rehearsal database, workers, credentials and external effects isolated from production.

Use Java 17+, Bash, Maven and the database setup from the relevant [deployment guide](../../website/docs/deployment/overview.md). Install the exact candidate commit's BOM, Spring Boot starter and store artifacts into the shared Maven repository using the repository build instructions. Record the commit and artifact version. For the SQL Server fixture, enable READ_COMMITTED_SNAPSHOT and ALLOW_SNAPSHOT_ISOLATION. MongoDB requires a replica set.

| Store argument | Connection supplied by the operator | Backup and restore used in the 0.6.0 rehearsal |
| --- | --- | --- |
| postgresql | `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD` | Cold volume copy |
| mysql | Same JDBC variables | Logical dump |
| oracle | Same JDBC variables, pointing to the application schema in the PDB | Cold volume copy |
| sqlserver | Same JDBC variables, pointing to the rehearsal database | Native database backup with checksums |
| mongodb | `SPRING_DATA_MONGODB_URI`, including database name and replica set | Logical archive |

## Seed and back up

From this directory, choose a store, its candidate version and a fresh **absolute** evidence path. Set the connection variables for a new empty database dedicated to this run.

```bash
store=postgresql
candidate=0.7.0-SNAPSHOT
evidence=$(mktemp -d)
set -o pipefail
./run "$store" seed 0.6.1 "$evidence" | tee "$evidence/seed.log"
```

The seed process writes the original IDs to `ids.properties`. Before it exits, it verifies one successful job with one retained execution, a pending standalone job, a pending workflow root with one dependent branch, and a recurring schedule. Each task invocation is logged in `seed.attempts`. The side-effect journal `seed.effects` must contain only the retained job. Keep these files outside the database backup.

Take the backup after the seed process exits. Keep credentials in your existing client configuration. Use the matching database major version, database name, schema owner and configuration when restoring. Record the backup checksum and verify it before each restore.

- **MySQL** — run `mysqldump --single-transaction --routines --triggers "$database" > "$dump"` on the stopped-writer fixture. For a restore, provision an empty database with the same name on a separate server and run `mysql "$database" < "$dump"` against it.
- **MongoDB** — with writers stopped, run `mongodump --uri="$source_uri" --archive="$dump"` for the fixture database. To restore into a fresh replica set, run `mongorestore --uri="$restore_uri" --archive="$dump"`. Use the same database name in both connection settings.
- **SQL Server** — stop writers and run `BACKUP DATABASE [ratchet] TO DISK = N'/backup/ratchet.bak' WITH COPY_ONLY, CHECKSUM;` followed by `RESTORE VERIFYONLY FROM DISK = N'/backup/ratchet.bak' WITH CHECKSUM;`. Use a fresh backup path accessible to SQL Server. On each independent destination, attach or transfer that verified backup to the server, issue `RESTORE DATABASE [ratchet] FROM DISK = N'/backup/ratchet.bak' WITH CHECKSUM;`, then `DBCC CHECKDB ([ratchet]) WITH NO_INFOMSGS;`. Use `RESTORE FILELISTONLY` and `WITH MOVE` if the destination paths differ.
- **PostgreSQL and Oracle** — for the single-volume Docker fixture, stop the database cleanly and wait for shutdown. Archive the whole data volume, including hidden files, and restore into a newly allocated volume. Start a separate database container using the same image, settings and data mount point, and wait for database readiness. For installations spread across multiple volumes or tablespaces use a database-native consistent backup instead.

```bash
# source_volume is the named volume from the stopped database container.
docker run --rm --network none -v "$source_volume:/source:ro" alpine \
  tar czf - -C /source . > "$dump"
sha256sum "$dump" > "$dump.sha256"

# For each restore, keep the upgraded volume intact and allocate an empty one.
sha256sum -c "$dump.sha256"
restored_volume=$(docker volume create)
docker run --rm -i --network none -v "$restored_volume:/restore" alpine \
  tar xzf - -C /restore < "$dump"
```

## Migrate, resume and restore

1. Point the connection variables at the isolated database containing the 0.6.1 fixture. Follow the [upgrade guide](../../website/docs/deployment/rolling-upgrades.md) to compare the inventory and rehearse the migration. The runner uses Spring Boot's default schema migration on startup with job claiming drained. To rehearse external provisioning, migrate separately and export `RATCHET_SCHEMA_AUTO_MIGRATE=false` before starting the candidate.
2. Run the upgrade phase. Once pre-run inventory checks pass, the worker resumes the two pending roots and branch. The harness checks for one successful history per job, exactly three new invocation records and side effects, and workflow order. Save the candidate's original `upgrade.effects` outside the backup.
3. Restore the backup into an independent database and point the connection variables at it. The rollback phase runs 0.6.1 with an empty external sink. Three pending tasks execute again because restoring the database also restores their pre-execution state.
4. To exercise reconciliation, restore the same backup **again**, with a working 0.6.1 connection to this fresh restore. Use the original evidence directory. While drained, this phase checks the pending IDs and the three observed upgrade effects. The single-worker task sink consults that same journal by fixture label before recording each effect. The original ledger must be byte-for-byte unchanged after three fresh invocation attempts. Applications need their own durable idempotency keys and reconciliation rules.

```bash
./run "$store" upgrade "$candidate" "$evidence" | tee "$evidence/upgrade.log"
# Switch to the first restored database.
./run "$store" rollback 0.6.1 "$evidence" | tee "$evidence/rollback.log"
# Switch to the second restored database, keeping the original external journal.
./run "$store" reconcile 0.6.1 "$evidence" | tee "$evidence/reconcile.log"
```

Save the database version, source tag, candidate SHA, backup checksum, all phase logs, attempt journals and effect journals. Redact connection details before sharing. Record each store's result and any missing coverage in the [0.6.0 rehearsal issue](https://github.com/ratchet-run/ratchet/issues/474).

## Rehearse legacy keys and recurring tags

These legacy scenarios require a separate fixture. Run the seed and backup steps above with 0.5.0 in a fresh evidence directory. Restore that 0.5.0 backup to a separate disposable database, keep workers and other writers stopped, and use a fresh evidence directory with a copy of the original `ids.properties`. Set the same connection variables as for the workflow rehearsal. The following phases run in order against that single restore.

```bash
set -o pipefail
./run "$store" key-seed 0.5.0 "$evidence" | tee "$evidence/key-seed.log"
./run "$store" key-refusal "$candidate" "$evidence" | tee "$evidence/key-refusal.log"
./run "$store" key-repair 0.5.0 "$evidence" | tee "$evidence/key-repair.log"
./run "$store" key-clean "$candidate" "$evidence" | tee "$evidence/key-clean.log"
./run "$store" key-migrate "$candidate" "$evidence" | tee "$evidence/key-migrate.log"
```

The seed adds two lock names with different owners whose spellings collide under Java `strip()`. The SQL Server fixture uses a leading ASCII space because its 0.5.0 lock column can use a non-Unicode code page. Other stores use U+3000 and U+2028. It also adds two spellings of a tag to the original recurring master. The candidate preflight must reject the padded lock and report its raw and normalized names. The fixture explicitly gives that owner's lock a distinct name and checks both owners survived the transaction. After clean preflight, the final phase runs the candidate's SQL migrations or MongoDB collection initialization without starting a worker. It reads the original master's stored tags and verifies exactly one `gpu` remains before recurring discovery can change it. Keep the original backup and workflow rehearsal journals for the independent upgrade and restore phases above.

## Rehearse provider IDs, waiting signals and GPU claims

Restore the original populated 0.5.0 backup again. Use a fresh evidence directory with its
`ids.properties`. The acceptance phases share this restore and its evidence directory. On SQL
Server run them on both the legacy Windows-1252 profile (`RATCHET_ACCEPT_SQLSERVER_PROFILE=legacy`)
and a UTF-8 profile (`RATCHET_ACCEPT_SQLSERVER_PROFILE=utf8`). Use a fresh published-0.5.0
fixture for each collation. The legacy `VARCHAR` column converts the submitted signal's final
U+3000 to an ASCII space. The UTF-8 profile must persist U+3000 exactly.

```bash
set -o pipefail
./run "$store" accept-seed 0.5.0 "$evidence" | tee "$evidence/accept-seed.log"
./run "$store" accept-inspect 0.5.0 "$evidence" | tee "$evidence/accept-inspect.log"
./run "$store" accept-refusal "$candidate" "$evidence" | tee "$evidence/accept-refusal.log"
./run "$store" accept-repair 0.5.0 "$evidence" | tee "$evidence/accept-repair.log"
./run "$store" accept-clean "$candidate" "$evidence" | tee "$evidence/accept-clean.log"
./run "$store" accept-migrated "$candidate" "$evidence" | tee "$evidence/accept-migrated.log"
./run "$store" accept-claim "$candidate" "$evidence" | tee "$evidence/accept-claim.log"
```

The 0.5.0 application supplies a custom `NodeIdentityProvider` whose ID starts and ends with an
ASCII space. This provider registers its own heartbeat on application startup through the released
store SPI. Automatic heartbeats in 0.5.0 cover only the default provider. The application also
submits a waiting job whose signal ends in U+3000, a one-off with the tag `GPU`, and an annual
recurring master with that same tag. It records their IDs in `accept-ids.properties`. Published
0.5.0 stores the one-off tag as `gpu` and the recurring tag as `GPU`.

With all writers stopped, the candidate preflight must identify both padded fields. The repair
checks the original identities and the availability of each destination spelling. After the
candidate's migrations, both GPU tags must read back as `gpu` before the worker starts. The
candidate advances the original master's next fire on this isolated database and starts claiming
with `requireTags("GPU")`. The occurrence checks its own persisted master ID during execution.
The harness verifies one successful execution by the GPU worker for both the original one-off and
the occurrence. On MySQL and SQL Server it also verifies that separate queries for `alice` and
`Alice` return only the job submitted by the corresponding principal.
