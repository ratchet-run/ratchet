#!/usr/bin/env bash
# Resolve the real consumer graph and require its managed protobuf JAR and POM.
set -euo pipefail
artifacts=$(mktemp -d)
trap 'rm -rf "$artifacts"' EXIT
mvn -B -ntp "$@" -f integrations/ratchet-micronaut/consumer-tests/pom.xml \
  -Pmn5 -Dstore=mysql -pl :sql-consumer -am test-compile dependency:copy-dependencies \
  -DincludeGroupIds=com.google.protobuf -DincludeArtifactIds=protobuf-java \
  -Dmdep.copyPom=true "-DoutputDirectory=$artifacts"

shopt -s nullglob
jars=("$artifacts"/protobuf-java-*.jar)
if [[ ${#jars[@]} != 1 || ! -s "${jars[0]}" || ! -s "${jars[0]%.jar}.pom" ]]; then
  echo 'The managed protobuf-java JAR and its matching POM are required before saving this cache.' >&2
  exit 1
fi
