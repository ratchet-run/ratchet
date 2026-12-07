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

## Quarkus 4

Use JDK 21 and select the Ratchet version containing the Quarkus 4 extension. The
profile uses the `ratchet-quarkus4` artifact and Quarkus 4.0.1. Run this from the
example directory.

```bash
mvn -B -ntp -Pquarkus4 -Dratchet.version="$RATCHET_VERSION" clean package
```

Start the packaged application with an empty PostgreSQL 16 database. Ratchet applies its
schema at startup. Use the PostgreSQL URL and credentials for your development database.

```bash
QUARKUS_DATASOURCE_JDBC_URL=jdbc:postgresql://localhost:5432/ratchet \
  QUARKUS_DATASOURCE_USERNAME=ratchet QUARKUS_DATASOURCE_PASSWORD=ratchet \
  java -jar target/quarkus-app/quarkus-run.jar
```

To test a development checkout, first install the extension and PostgreSQL
store from the repository root, then set `RATCHET_VERSION` to the installed
version for the example build.

```bash
mvn -B -ntp -Pquarkus4-distribution -pl :ratchet-quarkus4-deployment,:ratchet-store-postgresql \
  -am -DskipTests install
```

## Notes

- The `ratchet.version` property selects the published Ratchet release used by this example.
- On Docker Engine 29 or newer, if Dev Services reports `client version ... is too old`, create
  `~/.docker-java.properties` containing `api.version=1.44`.
- For a production datasource, schema strategy, and the MongoDB flavor, see the
  [Quarkus deployment guide](../../website/docs/deployment/quarkus.md).
