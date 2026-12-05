#!/usr/bin/env bash
set -euo pipefail

repository="${RUNNER_TEMP:?}/ratchet-chaos-repository"
java17=${CHAOS_STAGE_JAVA_HOME:?}
boot_version=${CHAOS_BOOT_VERSION:?}
consumer=integrations/ratchet-spring-boot/consumer-tests
test_class=RatchetPersistenceMetadataTest
test_method=metadataViewUsesItsOwnIdentity
report="$consumer/sql/target/failsafe-reports/TEST-run.ratchet.spring.boot.autoconfigure.jpa.$test_class.xml"
maven=(mvn -B -ntp "-Dmaven.repo.local=$repository")

stage_and_probe() {
  local store=$1
  shift
  # Rebuild Ratchet from the same third-party files that will go in the archive.
  rm -rf -- "$repository/run/ratchet"
  JAVA_HOME="$java17" PATH="$java17/bin:$PATH" "${maven[@]}" "$@" \
    -pl ":ratchet-spring-boot-starter,:ratchet-store-$store" -Pgithub -am clean install \
    -DskipTests -Dspotbugs.skip=true -Dspotless.skip=true
  # Select one metadata test so Failsafe loads its real provider without starting a database.
  "${maven[@]}" "$@" -f "$consumer/pom.xml" -Dspring-boot.version="$boot_version" -Dstore="$store" \
    -Pchaos -pl :sql-consumer -am clean verify "-Dit.test=$test_class#$test_method" \
    -Dfailsafe.failIfNoSpecifiedTests=false -Dtest=NoJvmTests -Dsurefire.failIfNoSpecifiedTests=false
  python3 - "$report" "$test_method" "$store" <<'PY'
import sys
import xml.etree.ElementTree as ET

path, method, store = sys.argv[1:]
report = ET.parse(path).getroot()
counts = (report.get("tests"), report.get("failures"), report.get("errors"), report.get("skipped"))
if counts != ("1", "0", "0", "0") or report.find(f"./testcase[@name='{method}']") is None:
    sys.exit(f"{store}: expected one passing Failsafe case for {method}")
print(f"{store}: Failsafe dependency probe passed")
PY
}

# The writer already ran the full PostgreSQL chaos job with this repository.
stage_and_probe mysql
for store in mysql postgresql; do
  stage_and_probe "$store" -o
done
