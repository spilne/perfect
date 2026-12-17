#!/usr/bin/env bash
set -euo pipefail
cd packages/integration
bundle=".suite-cluster-$$.mjs"
dir=$(mktemp -d "${TMPDIR:-/tmp}/perfect-kafka-XXXXXXXX")
cleanup() {
  rm -f "$bundle"
  if [[ -f "$dir/compose.yaml" ]]; then
    docker compose -p "$project" -f "$dir/compose.yaml" down -v -t 5
    rm -f "$dir/compose.yaml"
  fi
  rmdir "$dir"
}
project=$(basename "$dir" | tr '[:upper:]' '[:lower:]')
trap cleanup EXIT
bun build src/run-cluster.ts --target=node --external=kafkajs --external=@platformatic/kafka --outfile="$bundle"
node_modules/.bin/node "$bundle" "$dir" "$project"
