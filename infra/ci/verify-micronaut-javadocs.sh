#!/usr/bin/env bash
set -euo pipefail
shopt -s nullglob

mvn "$@" -B -ntp -Pcentral \
  -pl :ratchet-micronaut-processor,:ratchet-micronaut,:ratchet-micronaut-jpa,:ratchet-micronaut-mongodb -am \
  clean install -DskipTests -Dspotbugs.skip=true
page_output=$(mktemp)
trap 'rm -f "$page_output"' EXIT
for entry in \
  ratchet-micronaut-processor:processor/CircuitBreakerProtectedMapper \
  ratchet-micronaut:RatchetAutoConfiguration \
  ratchet-micronaut-jpa:jpa/RatchetJpaFactory \
  ratchet-micronaut-mongodb:mongodb/RatchetMongoFactory; do
  module=${entry%%:*}
  page=run/ratchet/micronaut/${entry#*:}.html
  jar=(integrations/ratchet-micronaut/"$module"/target/*-javadoc.jar)
  if (( ${#jar[@]} != 1 )); then
    echo "Expected one Javadoc attachment for $module, found ${#jar[@]}" >&2
    exit 1
  fi
  unzip -p "${jar[0]}" "$page" > "$page_output"
  test -s "$page_output"
done
