#!/bin/bash
# The workloads bench as a counting build: `--cfg gateline_probe`, against a copy of tokio
# patched to count what its workers do. Under each row comes a second line: wakes and the
# ones that crossed workers, polls, ticks and who made them, steals, parks, each per
# operation.
#
#   benches/study/counted.sh [words that pick rows and columns, as the bench takes them]
#   WORKERS=1 benches/study/counted.sh "=enter" 16/16
#
# The copy is made under target/probe from the tokio source cargo has fetched, and patched
# with the file beside this script. Counting costs a few percent, so take times from the
# ordinary build and counts from this one.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
cd "$root"
version=1.54.1
source=$(cargo metadata --format-version 1 --features tokio | python3 -c '
import json, sys
for package in json.load(sys.stdin)["packages"]:
    if package["name"] == "tokio" and package["version"] == sys.argv[1]:
        print(package["manifest_path"].rsplit("/", 1)[0])
' "$version")
if [ -z "$source" ]; then
    echo "Cargo.lock does not name tokio $version, which the patch is for" >&2
    exit 1
fi
copy="$root/target/probe/tokio-$version"
if [ ! -f "$copy/src/probe.rs" ]; then
    rm -rf "$copy"
    mkdir -p "$copy"
    cp -r "$source/." "$copy"
    (cd "$copy" && patch -p1 --quiet < "$here/tokio-$version-probe.patch")
fi
# RUSTFLAGS replaces the flags .cargo/config.toml sets, so say them again.
flags="--cfg gateline_probe"
case "$(uname -m)" in
    aarch64 | arm64) flags="$flags -C target-feature=+lse" ;;
esac
# A patched dependency rewrites the lock file. Put it back.
lock=$(mktemp)
cp Cargo.lock "$lock"
trap 'cp "$lock" Cargo.lock; rm -f "$lock"' EXIT
RUSTFLAGS="$flags" CARGO_TARGET_DIR="$root/target/probe/build" \
    cargo bench --quiet --bench workloads --features tokio \
    --config "patch.crates-io.tokio.path=\"$copy\"" -- "$@"
