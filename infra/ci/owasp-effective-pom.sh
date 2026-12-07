#!/usr/bin/env bash
set -euo pipefail

exec mvn -B -ntp -DskipTests org.apache.maven.plugins:maven-help-plugin:3.6.0:effective-pom \
  -Doutput=target/owasp-effective-pom.xml
