# Dependency license checks

## Required local policy

`check-dependency-licenses.sh` resolves compile/runtime dependencies across the
default Maven reactor and checks their effective POM license metadata against
`dependency-license-policy.json`. The inventory includes unpublished test and
load-test modules as well as published modules. Test, provided, and system scopes
are excluded, as in the existing gate. Optional compile/runtime dependencies are
included. This is a dependency-metadata check; it does not scan source files,
bundled third-party code, or every optional Maven profile.

The gate runs on code PRs, merge-queue groups, main builds, and release
verification. It needs Java 21, Maven, and Python 3.10 or newer:

```sh
mvn -B -ntp -DskipTests -Dspotbugs.skip=true -Dmaven.javadoc.skip=true install
bash infra/ci/check-dependency-licenses.sh
```

After Maven artifacts and plugins have been downloaded, verify without network
resolution:

```sh
bash infra/ci/check-dependency-licenses.sh --offline
```

There are no Eclipse or ClearlyDefined requests in either invocation. Maven
resolution still requires repository availability on a cold cache. The gate
deletes the previous aggregate inventory, forces regeneration, and rejects
unresolved reactor modules, missing or unknown license names, empty inventories,
and malformed reports. Logs and inventory are uploaded even when CI fails.

### Reviewing dependency changes

Dependencies pass when every declared license name maps through `licenseAliases`
to an allowed SPDX term. Version bumps and new artifacts using these names need
no policy entry. Effective POM licenses may be inherited from a parent POM.

When the gate fails:

1. Inspect `target/generated-sources/license/dependency-licenses.json` and the
   Maven log. Read the POM and relevant upstream LICENSE and NOTICE files.
2. Add a new name to `licenseAliases` only when its meaning is unambiguous.
   Keep generic names such as `Public Domain` unaliased.
3. For copyleft, dual-license choices, or exceptions, add an `artifacts` entry
   keyed by `groupId:artifactId`. Record declared names and URLs, an SPDX
   expression, HTTPS evidence, and any exception justification or useful note.
   `OR` permits a choice; `AND` requires both; `WITH` applies an exception.
   Multiple POM declarations do not establish an `OR` relationship by themselves.
4. Keep alias and artifact keys sorted. Run the gate and its tests, and include
   policy changes with the dependency PR.

Artifact reviews apply across versions with matching canonical license metadata:
aliased names compare by SPDX term, while unaliased names and URLs compare
exactly. Changed metadata requires a fresh evidence review. A later version
whose declared licenses are all allowed passes without the artifact review.
Evidence links are for reviewers; CI does not fetch them. Disallowed expressions
require a documented `exception`. A missing license URL can be reviewed using
other evidence; a missing license name cannot. Policy edits are human review
decisions. Do not add blanket group-ID exceptions.

Ratchet's own modules are identified by exact coordinates from this checkout's
POM tree and must retain the recorded Apache declaration. Their versions follow
the source checkout, so a release version bump does not require third-party
policy changes. Other artifacts under `run.ratchet` receive no group-wide bypass.

Run the policy, wrapper, and audit-reporting controls without Maven or services:

```sh
python3 -m unittest discover -s infra/ci -p 'test_*.py' -v
```

## Scheduled Eclipse Dash audit

`license-audit.yml` runs weekly and through **Run workflow**. It installs the
reactor, then queries Dash for external compile/runtime dependencies. Ratchet's
own group is excluded from this supplementary service lookup. The required local
gate independently checks exact reactor identities and license metadata.

The lookup has a ten-minute limit and makes one attempt. The workflow retains
the Maven log, CSV report if available, and status for 30 days. Outcomes are:

| Outcome | Workflow result | Action |
| --- | --- | --- |
| Complete, all approved | Success | Retain audit evidence. |
| Complete, review needed | Failure: review required | Inspect the flagged dependencies and update policy or dependencies as needed. |
| Timeout, setup failure, or incomplete report | Failure: audit unavailable | Inspect the service/build failure and rerun when available. No clean result was established. |

Failures are visible in Actions and the job summary and use GitHub's configured
workflow-failure notifications. Maintainers should subscribe to failed workflow
runs. This workflow is separate from `CI required`, so an external service outage
does not block unrelated PRs. A release review should include the latest completed
audit and any unresolved findings; this PR does not add a release-time service
dependency or authorize publication.

## Pull request lane selection

`affected_lanes.py` reads the reactor POMs and selects lanes whose module
closures contain changed modules. Pull requests use a reduced matrix that
covers every selected dimension value. Every other event selects the full
matrix and the full unit suite; the merge queue still skips heavy lanes.

### Parallel tests

After selecting the affected rows, `parallel_tests.py` divides long PR jobs
among runners. Unit tests and Jakarta EE 11 tests use disjoint sets of Maven
modules. The merge queue also uses the unit split. Main, manual validation
and releases keep their original test invocations.

On PRs, each managed pair has three jobs. One runs core and resource tests,
one runs the TCK and batch tests, and the third runs everything else. The
required `store-integration` matrix runs each store in the selected Maven
reactors once. When WildFly/MySQL is selected, a required job rebuilds
aggregate coverage from its three deployment jobs and the store jobs.
It checks for all three deployment inputs and MongoDB execution data.

Spring Boot and Micronaut split the slower SQL consumer rows by test class.
The remaining job runs every class outside the named groups and all packaged
integration tests. Quarkus separates extension tests from their dependencies.
Spring Boot SQL AOT and native verification run independently. When adding a
test, keep the default Maven naming conventions so it runs automatically.

On PRs the chaos jobs separate crash and stale-owner scenarios from the
remaining scenarios. Both groups run against PostgreSQL and MySQL.

On main and release builds WildFly/MySQL still runs its store tests locally
for JaCoCo. That leaves SQL Server in the standalone store matrix. Merge
groups skip the managed and standalone store matrices.

The `mysql-read-committed` job runs the MySQL store suite with
`-Dratchet.mysql.test.isolation=2` whenever the MySQL store's module closure
changes (the store, the shared store code, the TCK or anything they depend on),
and on every non-PR event. The `mariadb-store` job runs the same suite with
MariaDB's own driver, for the same changes, once with
`-Dratchet.mysql.test.image=mariadb:10.11` and once with `mariadb:12.3.4`. Both
legs use the server defaults, so 12.3 runs with `innodb_snapshot_isolation` on.
The `mariadb-integration` job runs two managed MySQL cells on MariaDB 12.3.4
and checks the statement hint in the server's general log. The
`wildfly-managed` row uses Hibernate, MySQL Connector/J and a READ COMMITTED
pool. The `glassfish-managed` row uses EclipseLink, MariaDB Connector/J
(`-Dratchet.mysql.test.driver=mariadb`) and a REPEATABLE READ pool
(`-Dratchet.mysql.test.isolation=4`). `MariadbPoolIT` checks each row's driver,
isolation level and snapshot setting. The job runs when the managed MySQL
deployment's module closure changes and on every non-PR event. The merge queue
and managed-only runs skip it. All three jobs are part of `CI required`.

The Spring Boot consumer lane has one row that compiles Ratchet on Java 21 and
runs the consumer on Java 17, matching how releases are built. Pull requests keep
that row as its own group, so it runs whenever the PostgreSQL consumer rows are selected.

The `spring_micrometer` lane is never reduced. It keeps both Boot JVM cells and
the Boot 4.1.1 native cell whenever selected.

Run locally from the repository root with a newline-separated list of changed
repository-relative paths, or select the full matrix:

```sh
python3 infra/ci/affected_lanes.py --changed-files changed-files.txt
python3 infra/ci/affected_lanes.py --full
```

Micronaut consumer and native lanes cover mn4 and mn5 across all five stores.
Consumer rows pair mn4 with Java 17 and mn5 with Java 25; native jobs use Java 25.
PR diagonal reduction preserves these pairs and covers every selected store and
lane. Changes in the independent Micronaut consumer-tests reactor trigger both
Micronaut lanes, just as Spring consumer-tests changes trigger the Spring lanes.

## Consumer build jar check

On GraalVM, `run-consumer-build.sh` turns the Graal JIT off in Maven's JVM, so
javac runs on C2. Every known failure of this kind happened on GraalVM, and in
the one with a jar check all 1473 jars were intact. `native-image` runs in its
own process and keeps its own compiler.

`run-consumer-build.sh` checks jars only when javac fails with
`COMPILATION ERROR` and `invalid header field (line N)`. A fresh JVM reads
each jar in the Maven repository and the consumer tests as javac does.

- If every jar reads cleanly, the wrapper retries the build once.
- If only third-party jars are damaged, the wrapper deletes them and retries
  once. Maven resolves them again.
- If a staged Ratchet jar or a consumer jar is damaged, the build stops.
  It also stops if the check itself fails.

The job uploads the original log and any retry log. For `native-build.log`,
the retry log is `native-build-retry.log`. The `native-build-jar-check/`
directory holds the check output, the damaged jar list and copies, and the
consumer jars from before the retry. `sha256.txt` lists checksums for the
consumer and staged Ratchet jars.

## PR and merge queue validation

The CI workflow calls `affected_lanes.py --github-event` against the checked-out
merge commit. The planner compares PRs with their first parent and merge groups
with the event's base SHA. A missing, empty or unverifiable diff selects full
validation for the event. Queue groups with unmapped code also retain the full
unit suite. Pushes to main and release verification retain the complete matrix.

The planner emits the required job IDs, Maven scopes and matrix inputs.
`CI required` checks that each selected job succeeded. Chaos remains outside
that gate. CodeQL and OWASP share the Java impact decision. Website-only
changes still run the website build and accessibility checks on the PR.
Qodana runs on main, release branches, manual dispatch and configuration PRs.

Inspect the selection summary in Actions. A shadow suggestion for an engine
test change does not remove any jobs. To replay a PR locally, supply a file
with one path per line to `python3 infra/ci/affected_lanes.py --changed-files FILE`.
Use `--full` for the release matrix.

### Measuring a completed CI attempt

Set GH_BIN to the GitHub CLI executable and RUN_ID and ATTEMPT to the
workflow run ID and attempt number.

```sh
"$GH_BIN" api --paginate --slurp \
  "repos/ratchet-run/ratchet/actions/runs/$RUN_ID/attempts/$ATTEMPT/jobs?per_page=100" |
  python3 infra/ci/run_metrics.py
```

Elapsed time spans the first job creation through the last executed job's
completion. Runner minutes sum execution durations across parallel jobs.
These are operational timings, not billed usage. Compare like events and
change categories separately. Reruns may execute only a subset of jobs.
