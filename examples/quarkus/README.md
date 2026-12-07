# Ratchet on Quarkus: runnable example

A minimal Quarkus application that runs a Ratchet job. It needs no database install and no schema
setup: in dev mode Quarkus Dev Services provisions a throwaway PostgreSQL container, and Ratchet
creates its own schema on startup.

This mirrors the [Quarkus Deployment quickstart](../../website/docs/deployment/quarkus.md).

## What it shows

- The three dependencies for the SQL flavor (`pom.xml`).
- Two-line configuration: a datasource kind and `ratchet.schema.auto-migrate=true`
  (`src/main/resources/application.properties`).
- A job (`Reports#rebuild`) submitted as a method reference (`ReportResource`).
- The mandatory class allowlist (`JobsClassPolicy`), without which Ratchet refuses to start.

## Run it

You need JDK 21 and a running Docker or Podman (for Dev Services).

```bash
quarkus dev
# or: mvn quarkus:dev
```

In another shell:

```bash
curl -X POST http://localhost:8080/reports
```

The log shows Dev Services starting PostgreSQL, Ratchet applying its migrations, then `report
rebuilt` when the job runs.

## Quarkus 4 preview

From the repository root, use JDK 21 and Maven 3.9.16 to package the PostgreSQL example
with Quarkus 4.0.1. Select both the example and the extension deployment module so that
Quarkus can load the extension's build steps from the Maven reactor.

```bash
mvn -B -ntp -Pquarkus4 \
  -pl examples/quarkus,integrations/ratchet-quarkus/deployment -am \
  -Dmaven.test.skip=true clean package
```

Start the packaged application with an empty PostgreSQL 16 database. Ratchet applies its
schema at startup. Use the PostgreSQL URL and credentials for your development database.

```bash
QUARKUS_DATASOURCE_JDBC_URL=jdbc:postgresql://localhost:5432/ratchet \
  QUARKUS_DATASOURCE_USERNAME=ratchet QUARKUS_DATASOURCE_PASSWORD=ratchet \
  java -jar examples/quarkus/target/quarkus-app/quarkus-run.jar
```

The preview uses reactor snapshots and disables Maven install and deploy for the Quarkus 4
extension artifacts. The default example uses the published Quarkus 3 extension and runs
with JDK 21. Ratchet's shared core artifacts target Java 17.

## Notes

- The `ratchet.version` property selects the published Ratchet release used by this example.
- On Docker Engine 29 or newer, if Dev Services reports `client version ... is too old`, create
  `~/.docker-java.properties` containing `api.version=1.44`.
- For a production datasource, schema strategy, and the MongoDB flavor, see the
  [Quarkus deployment guide](../../website/docs/deployment/quarkus.md).
