#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
export GOWORK=off

# A release tag pushed with HEAD must not make the check compare HEAD to itself.
# For a pull_request merge commit the first parent is the target branch.
base=$(git tag --merged 'HEAD^' --sort=-version:refname --list 'v*' |
    awk '/^v[0-9]+\.[0-9]+\.[0-9]+$/ && !found { print; found=1 }')
if [[ -z "$base" ]]; then
    echo "No previous stable release found. Fetch the full history and tags." >&2
    exit 1
fi
echo "Checking public Go API against $base"

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
mkdir "$tmp/base"
git archive "refs/tags/$base" | tar -x -C "$tmp/base"
GOBIN="$tmp" go install golang.org/x/exp/cmd/apidiff@v0.0.0-20261221221335-b60be12c2001

# Discover packages in the release so that deleting one cannot bypass the check.
list_packages() {
    go list -f '{{.ImportPath}} {{.Name}}' ./... |
        awk '$2 != "main" && $1 !~ /(^|\/)internal(\/|$)/'
}
(cd "$tmp/base" && list_packages) > "$tmp/released"
list_packages > "$tmp/current"
if [[ ! -s "$tmp/released" ]]; then
    echo "No public packages found in $base" >&2
    exit 1
fi

failed=0
while read -r path name; do
    if ! grep -Fxq -- "$path $name" "$tmp/current"; then
        echo "Removed or renamed package $path ($name)" >&2
        failed=1
        continue
    fi
    echo "Checking $path"
    (cd "$tmp/base" && "$tmp/apidiff" -w "$tmp/base.api" "$path")
    # apidiff reports incompatibilities on stdout with a successful exit status.
    "$tmp/apidiff" -incompatible "$tmp/base.api" "$path" > "$tmp/incompatible"
    if [[ -s "$tmp/incompatible" ]]; then
        cat "$tmp/incompatible" >&2
        failed=1
    fi
done < "$tmp/released"
exit "$failed"
