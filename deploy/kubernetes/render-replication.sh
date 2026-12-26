#!/usr/bin/env bash
# Produce plain kubectl manifests from the same chart used by Helm releases.
set -euo pipefail
out=${1:?usage: render-replication.sh OUTPUT_DIRECTORY [VALUES_FILE]}
chart="$(cd "$(dirname "$0")/../helm/spooltail" && pwd)"
values=(-f "$chart/values-production.yaml" -f "$chart/values-replication.yaml")
if [[ -n ${2:-} ]]; then values+=(-f "$2"); fi
mkdir -p "$out"
for operation in initialize serve; do
  helm template "${RELEASE:-spooltail}" "$chart" --namespace "${NAMESPACE:-tasks}" \
    "${values[@]}" --set replication.enabled=true --set-string "replication.operation=$operation" \
    > "$out/spooltail-$operation.yaml"
done
