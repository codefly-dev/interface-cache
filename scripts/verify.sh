#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
export GOWORK=off
if [ "$#" -eq 0 ]; then
    set -- definition go/cache go/sources/objectstorage
fi
for module do
    GOTOOLCHAIN=go$(awk '$1 == "go" { print $2; exit }' "$module/go.mod")
    export GOTOOLCHAIN
    go -C "$module" build ./...
    go -C "$module" vet ./...
    go -C "$module" mod tidy -diff
    go -C "$module" test -race -count=1 -v -timeout 30m ./...
done
