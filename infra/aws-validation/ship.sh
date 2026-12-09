#!/usr/bin/env bash
# Builds publisher-worker from this checkout and installs it with the harness on the harness instance.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
export AWS_REGION=${AWS_REGION:-$(terraform -chdir="$here" output -raw region)}
bucket=$(terraform -chdir="$here" output -raw bucket)

"$root/gradlew" -p "$root" -q :publisher-worker:installDist

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/pkg/worker/build/install"
cp "$root/publisher-worker/Dockerfile" "$stage/pkg/worker/"
cp -R "$root/publisher-worker/build/install/publisher-worker" "$stage/pkg/worker/build/install/"
cp "$here"/harness/* "$stage/pkg/"
tar --no-xattrs -czf "$stage/harness.tgz" -C "$stage/pkg" .
aws s3 cp --quiet "$stage/harness.tgz" "s3://$bucket/harness.tgz"

"$here/remote.sh" harness-update
