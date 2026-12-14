#!/usr/bin/env bash
# Central Portal token from https://central.sonatype.com/account
set -euo pipefail
api=https://central.sonatype.com/api/v1/publisher
auth=$(printf '%s:%s' "${OSSRH_USERNAME:?}" "${OSSRH_TOKEN:?}" | base64 -w0)
echo "::add-mask::$auth"
request() {
  curl --silent --show-error --fail-with-body --max-time 300 \
    --header @- "$@" <<< "Authorization: Bearer $auth"
}

# Upload once. Only the operator publishes after reviewing the validated deployment.
id=$(request --form bundle=@target/central/checked.zip \
  "$api/upload?publishingType=USER_MANAGED&name=run.ratchet:ratchet:${RELEASE_VERSION:?}")
echo "Staged Central deployment $id"
for _ in {1..120}; do
  status=$(request --retry 3 --request POST "$api/status?id=$id")
  state=$(jq -er '.deploymentState' <<< "$status")
  case "$state" in
    VALIDATED) exit 0 ;;
    PENDING|VALIDATING) sleep 10 ;;
    *) echo "::error::Central deployment $id returned $state"
       jq '.errors' <<< "$status"
       exit 1 ;;
  esac
done
echo "::error::Timed out waiting for Central deployment $id"
exit 1
