#!/usr/bin/env bash

set -euo pipefail

THIS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
POM_FILE="$THIS_DIR/pom.xml"
LIB_DIR="$THIS_DIR/lakehouse/libs"

if ! command -v mvn >/dev/null 2>&1; then
  echo "Fetch failed: mvn (Apache Maven) is not available in PATH." >&2
  exit 1
fi

declare -a COORDS=(
  "com.amazonaws:aws-java-sdk-bundle:1.11.271"
  "com.amazonaws:aws-java-sdk-bundle:1.12.261"
  "com.google.guava:guava:27.0-jre"
  "com.google.guava:guava:31.0.1-jre"
  "org.apache.hadoop:hadoop-aws:3.1.0"
  "org.apache.hadoop:hadoop-aws:3.3.2"
  "org.apache.hadoop:hadoop-common:3.3.2"
  "org.apache.hive:hive-exec:3.1.3"
  "org.apache.hive:hive-metastore:3.1.3"
  "org.apache.iceberg:iceberg-hive-runtime:1.4.0"
  "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.0"
  "org.apache.kafka:kafka-clients:3.2.0"
  "org.apache.thrift:libfb303:0.9.3"
  "com.oracle.database.jdbc:ojdbc8:21.5.0.0"
  "org.postgresql:postgresql:42.2.23"
  "org.apache.spark:spark-connect_2.12:3.5.6"
  "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6"
)

mkdir -p "$LIB_DIR"

# Ensure we can overwrite any stale directories masquerading as classpath jars
for coord in "${COORDS[@]}"; do
  IFS=":" read -r _ artifact version <<<"$coord"
  jar_path="$LIB_DIR/${artifact}-${version}.jar"
  if [[ -d "$jar_path" ]]; then
    rm -rf "$jar_path"
  fi
done

echo "Downloading direct dependencies to $LIB_DIR..."
if mvn -f "$POM_FILE" \
    dependency:copy-dependencies \
    -DexcludeTransitive=true \
    -DincludeTypes=jar \
    -DoutputDirectory="$LIB_DIR" \
    -Dmdep.overWriteReleases=true \
    -Dmdep.overWriteSnapshots=true \
    -Dmdep.useRepositoryLayout=false \
    -Dmdep.stripVersion=false \
    -q; then
  echo "Maven dependency copy completed."
else
  echo "Maven dependency copy failed; attempting direct downloads from Maven Central..." >&2
  for coord in "${COORDS[@]}"; do
    IFS=":" read -r group artifact version <<<"$coord"
    jar_name="${artifact}-${version}.jar"
    group_path="${group//./\/}"
    url="https://repo1.maven.org/maven2/${group_path}/${artifact}/${version}/${jar_name}"
    dest="$LIB_DIR/$jar_name"
    if [[ -d "$dest" ]]; then
      rm -rf "$dest"
    fi
    echo "Fetching ${coord} via $url"
    curl -fsSL "$url" -o "$dest"
  done
fi

echo "All requested JARs are available in $LIB_DIR"
