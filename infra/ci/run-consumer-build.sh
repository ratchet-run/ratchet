#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 5 || $4 != -- ]]; then
  echo "Usage: $0 <log> <maven-repository> <consumer-tests-dir> -- <command...>" >&2
  exit 2
fi
log=$1
repository=$2
consumers=$3
shift 4

# On GraalVM, compile with C2 in Maven's JVM. Under the Graal JIT, javac sometimes rejects the
# manifest of a jar that is intact. native-image runs in its own process and is not affected.
if java -XX:-UseJVMCICompiler -version > /dev/null 2>&1; then
  export MAVEN_OPTS="${MAVEN_OPTS:-} -XX:-UseJVMCICompiler"
fi

status=0
"$@" 2>&1 | tee "$log" || status=${PIPESTATUS[0]}
if (( status == 0 )); then
  exit 0
fi
if ! grep -Fq 'COMPILATION ERROR' "$log" ||
   ! grep -Eq 'invalid header field \(line [0-9]+\)' "$log"; then
  exit "$status"
fi

# The retry runs clean, so save the reactor jars first.
evidence=${log%.log}-jar-check
trap 'echo "::error title=Jar check failed::Could not save jar evidence." >&2; exit "$status"' ERR
repository=$(realpath "$repository")
consumers=$(realpath "$consumers")
mkdir -p "$evidence/reactor"
shopt -s nullglob globstar dotglob
{
  for jar in "$consumers"/*/target/**/*.jar; do
    [[ -f $jar ]] || continue
    copy="$evidence/reactor/${jar#"$consumers"/}"
    mkdir -p "${copy%/*}"
    cp -- "$jar" "$copy"
    sha256sum "$jar"
  done
  for jar in "$repository"/run/ratchet/**/*.jar; do
    [[ -f $jar ]] || continue
    sha256sum "$jar"
  done
} > "$evidence/sha256.txt"
trap - ERR

release=17
pattern='javac \[[^]]*release ([0-9]+)\]'
while IFS= read -r line; do
  if [[ $line =~ $pattern ]]; then
    release=${BASH_REMATCH[1]}
    break
  fi
done < "$log"

echo "::group::Check jar manifests for release $release"
check=0
java "$(dirname "$0")/CheckJarManifests.java" --release "$release" \
  --report "$evidence/damaged.txt" --evidence "$evidence/damaged" \
  "$repository" "$consumers" 2>&1 | tee "$evidence/check.log" || check=${PIPESTATUS[0]}
echo "::endgroup::"

case $check in
  0)
    echo "::warning title=Consumer compile retried::javac could not read a jar manifest, but every jar reads cleanly in a fresh JVM. No lasting damage was found. Retrying once. Evidence: $evidence."
    ;;
  3)
    deleted=()
    damaged=()
    while IFS= read -r jar; do
      # Maven can resolve only third-party dependencies again.
      if [[ $jar == "$repository/"*.jar && $jar != "$repository/run/ratchet/"* &&
            $jar != "$consumers/"* ]] && rm -- "$jar"; then
        deleted+=("$jar")
      else
        damaged+=("$jar")
      fi
    done < "$evidence/damaged.txt"
    if (( ${#damaged[@]} )); then
      echo "::error title=Damaged jar::Cannot repair ${damaged[*]}. Evidence: $evidence."
      exit "$status"
    fi
    echo "::warning title=Damaged jar deleted::Deleted ${deleted[*]}. Retrying once. Evidence: $evidence."
    ;;
  *)
    echo "::error title=Jar check failed::Checker exited with status $check. Evidence: $evidence."
    exit "$status"
    ;;
esac

retry=0
"$@" 2>&1 | tee "${log%.log}-retry.log" || retry=${PIPESTATUS[0]}
exit "$retry"
