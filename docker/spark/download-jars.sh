#!/usr/bin/env bash
# Telecharge les jars S3A (acces MinIO) avant "docker compose build".
# Ils ne sont pas versionnes dans Git (aws-java-sdk-bundle fait 280 Mo).
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p jars
for u in \
  https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
  https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
do
  f="jars/$(basename "$u")"
  curl -fL -C - --retry 5 -o "$f" "$u"
done
ls -lh jars
