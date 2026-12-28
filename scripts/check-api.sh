#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
export GOWORK=off

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
GOBIN="$tmp" go install golang.org/x/exp/cmd/apidiff@v0.0.0-20261221221335-b60be12c2001

# Discover packages in each release so that deleting one cannot bypass the check.
list_packages() {
    go list -f '{{.ImportPath}} {{.Name}}' ./... |
        awk '$2 != "main" && $1 !~ /(^|\/)internal(\/|$)/'
}

failed=0
for dir in . telemetry; do
    prefix=""
    if [[ "$dir" != . ]]; then
        prefix="$dir/"
    fi

    # Compare each module to its own release. Exclude tags on HEAD itself.
    base=$(git tag --merged 'HEAD^' --sort=-version:refname --list "${prefix}v*" |
        awk -v prefix="$prefix" 'substr($0, length(prefix)+1) ~ /^v[0-9]+\.[0-9]+\.[0-9]+$/ && !found { print; found=1 }')
    if [[ -z "$base" ]]; then
        echo "No previous stable release for $dir. Fetch full history and tags." >&2
        exit 1
    fi
    echo "Checking public Go API against $base"

    # Separate archives prevent the root tag's copy of telemetry from being used.
    archive="$tmp/base-$dir"
    mkdir "$archive"
    git archive "refs/tags/$base" | tar -x -C "$archive"
    if [[ ! -f "$archive/$dir/go.mod" || ! -f "$dir/go.mod" ]]; then
        echo "Missing go.mod for $dir in $base or the current checkout" >&2
        exit 1
    fi
    (cd "$archive/$dir" && list_packages) > "$tmp/released"
    (cd "$dir" && list_packages) > "$tmp/current"
    if [[ ! -s "$tmp/released" ]]; then
        echo "No public packages found in $base" >&2
        exit 1
    fi

    while read -r path name; do
        if ! grep -Fxq -- "$path $name" "$tmp/current"; then
            echo "Removed or renamed package $path ($name)" >&2
            failed=1
            continue
        fi
        echo "Checking $path"
        (cd "$archive/$dir" && "$tmp/apidiff" -w "$tmp/base.api" "$path")
        # apidiff reports incompatibilities on stdout with a successful exit status.
        (cd "$dir" && "$tmp/apidiff" -incompatible "$tmp/base.api" "$path") > "$tmp/incompatible"
        if [[ -s "$tmp/incompatible" ]]; then
            cat "$tmp/incompatible" >&2
            failed=1
        fi
    done < "$tmp/released"
done
exit "$failed"
