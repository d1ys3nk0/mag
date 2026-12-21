#!/bin/sh
set -eu
: "${GITHUB_REPOSITORY:?}" "${GITHUB_REF_NAME:?}" "${GITHUB_SHA:?}" "${GH_TOKEN:?}"
version=${GITHUB_REF_NAME#v}
image=ghcr.io/d1ys3nk0/stp
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
gh release download "$GITHUB_REF_NAME" --repo "$GITHUB_REPOSITORY" --dir "$tmp" \
    --pattern 'checksums.txt' --pattern 'stp_*.tar.gz'
(cd "$tmp" && sha256sum --check checksums.txt)
for os in linux darwin; do
    for arch in amd64 arm64; do
        archive="stp_${version}_${os}_${arch}.tar.gz"
        grep -Fq "  $archive" "$tmp/checksums.txt"
        tar tzf "$tmp/$archive" > "$tmp/files"
        for file in stp LICENSE README.md; do
            grep -Fxq "$file" "$tmp/files"
        done
    done
done
tar -xzf "$tmp/stp_${version}_linux_amd64.tar.gz" -C "$tmp" stp
test "$("$tmp/stp" version)" = "stp $version ($GITHUB_SHA)"

for tag in "$version" "${version%.*}" latest; do
    docker buildx imagetools inspect --raw "$image:$tag" > "$tmp/manifest"
    jq -e '[.manifests[] | select(.platform.os == "linux") | .platform.architecture]
           | contains(["amd64", "arm64"])' "$tmp/manifest" >/dev/null
    if [ "$tag" = "$version" ]; then
        cp "$tmp/manifest" "$tmp/release"
    else
        cmp "$tmp/release" "$tmp/manifest"
    fi
done
docker pull "$image:$version"
sh scripts/smoke-image.sh "$image:$version" "$version" "$GITHUB_SHA"
