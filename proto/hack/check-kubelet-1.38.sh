#!/bin/sh
# Compare packaged sources against the newest stable Kubernetes 1.38 patch.
# Never switch the submodule or build code from the upstream checkout.
set -eu

cd "$(dirname "$0")/../.."
pin=$(git rev-parse HEAD:proto/kubelet)
if [ "$(git -C proto/kubelet rev-parse HEAD)" != "$pin" ]; then
    echo "Initialize proto/kubelet at the repository pin $pin before comparing" >&2
    exit 1
fi
changes=$(git -C proto/kubelet status --porcelain --untracked-files=all)
if [ -n "$changes" ]; then
    echo "Local changes in proto/kubelet prevent comparison with the pinned sources" >&2
    exit 1
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
upstream=https://github.com/kubernetes/kubelet.git
git ls-remote --refs --tags "$upstream" 'refs/tags/v0.38.*' > "$tmp/tags"
patch=$(sed -n 's|^.*refs/tags/v0\.38\.\([0-9][0-9]*\)$|\1|p' "$tmp/tags" | sort -n | tail -1)
if [ -z "$patch" ]; then
    echo "No stable kubelet v0.38.x tag found" >&2
    exit 1
fi

tag=v0.38.$patch
git init --quiet --bare "$tmp/upstream"
git -C "$tmp/upstream" fetch --quiet --depth=1 --no-tags "$upstream" "refs/tags/$tag"
commit=$(git -C "$tmp/upstream" rev-parse 'FETCH_HEAD^{commit}')
printf 'Comparing kubelet pin %s with %s (%s)\n' "$pin" "$tag" "$commit"

cargo package --locked --list --allow-dirty -p k8s-device-plugin-proto > "$tmp/package"
if ! grep '^kubelet/.*\.proto$' "$tmp/package" > "$tmp/files"; then
    echo "No kubelet protocol sources in the package" >&2
    exit 1
fi

status=0
# Only the API versions selected by the package are in scope. A new
# sibling definition can change that API even when api.proto is unchanged.
sed 's|^kubelet/||; s|/[^/]*$||' "$tmp/files" | sort -u > "$tmp/dirs"
while IFS= read -r dir; do
    git -C "$tmp/upstream" ls-tree --name-only "$commit" -- "$dir/" > "$tmp/siblings"
    while IFS= read -r src; do
        case "$src" in *.proto) ;; *) continue ;; esac
        if ! grep -Fxq "kubelet/$src" "$tmp/files"; then
            echo "Review unpackaged protocol $src at $tag" >&2
            status=1
        fi
    done < "$tmp/siblings"
done < "$tmp/dirs"
while IFS= read -r file; do
    src=${file#kubelet/}
    pinned=$(git -C proto/kubelet rev-parse --verify "$pin:$src")
    if ! candidate=$(git -C "$tmp/upstream" rev-parse --verify "$commit:$src"); then
        echo "Cannot read $src at $tag" >&2
        status=1
    elif [ "$candidate" = "$pinned" ]; then
        echo "$src matches"
    else
        echo "Review $src at $tag ($pinned -> $candidate)" >&2
        status=1
    fi
done < "$tmp/files"
exit "$status"
