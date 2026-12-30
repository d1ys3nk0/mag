#!/bin/sh
set -eu

: "${MAG_TEST_DATABASE_URL:?set MAG_TEST_DATABASE_URL to an isolated PostgreSQL test database}"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
head=$(git rev-parse HEAD)
candidate="$tmp/mag-candidate"
go build -o "$candidate" ./cmd/mag

previous=${MAG_TEST_PREVIOUS_BINARY:-}
if [ -z "$previous" ]; then
    if [ "$(git rev-parse --is-shallow-repository)" = true ]; then
        printf '%s\n' 'Fetch complete Git history and tags or set MAG_TEST_PREVIOUS_BINARY.' >&2
        exit 1
    fi
    # Ignore tags on this revision and tags preceding PostgreSQL support.
    tags=$(git tag --merged "$head" --sort=-version:refname)
    tag=$(
        printf '%s\n' "$tags" |
        while IFS= read -r tag; do
            printf '%s\n' "$tag" | grep -Eq '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$' || continue
            ref=refs/tags/$tag
            [ "$(git rev-parse "$ref^{commit}")" != "$head" ] || continue
            git cat-file -e "$ref:internal/state/store.go" 2>/dev/null || continue
            printf '%s\n' "$tag"
            break
        done
    )
    if [ -n "$tag" ]; then
        printf 'Testing rollback to %s\n' "$tag"
        mkdir "$tmp/previous"
        git archive --output="$tmp/source.tar" "refs/tags/$tag"
        tar -xf "$tmp/source.tar" -C "$tmp/previous"
        previous="$tmp/mag-previous"
        (cd "$tmp/previous" && go build -o "$previous" ./cmd/mag)
    else
        printf 'No previous PostgreSQL release tag. Testing rollback to the candidate version.\n'
        previous=$candidate
    fi
fi
# Registry migration is a coordinated stop, not a mixed-version rollout.
# Retain the old binary for the migration test and exercise rolling rollback
# with compatible candidate binaries until a user-aware release exists.
legacy=
if ! "$previous" --help 2>&1 | grep -q 'mag users create'; then
    legacy=$previous
    previous=$candidate
    printf '%s\n' 'Previous release uses the legacy registry; testing coordinated migration separately.'
fi
MAG_TEST_LEGACY_BINARY="$legacy" MAG_TEST_CANDIDATE_BINARY="$candidate" MAG_TEST_PREVIOUS_BINARY="$previous" \
    go test -race -v -count=1 -timeout=3m ./scripts/rollout
