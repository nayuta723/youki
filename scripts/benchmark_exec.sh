#!/usr/bin/env bash
# Benchmark `youki run` + `youki delete` for one or more youki binaries.
#
# Usage: benchmark_exec.sh <workdir> <name>=<path to youki> [<name>=<path to youki>...]
#
# Must run as root. Writes the following files into <workdir>:
#   result.md        plain container, every binary
#   result-idmap.md  idmapped bind mount vs plain bind mount, only for binaries
#                    whose `youki features` reports idmap support
#
# Environment:
#   ROOTFS_DIR        reuse an existing rootfs instead of exporting busybox
#   CONTAINER_ENGINE  engine used to export busybox (default: docker)
#   MIN_RUNS          hyperfine --min-runs (default: 100)
#   WARMUP            hyperfine --warmup (default: 10)
set -euo pipefail

IDMAP_HOST_ID=100000
IDMAP_SIZE=65536

usage() {
    echo "usage: $0 <workdir> <name>=<youki> [<name>=<youki>...]" >&2
    exit 1
}

[[ $# -ge 2 ]] || usage
[[ $EUID -eq 0 ]] || { echo "$0 must run as root" >&2; exit 1; }

workdir=$(realpath -m "$1")
shift

names=()
declare -A youki
for arg in "$@"; do
    [[ $arg == *=* ]] || usage
    name=${arg%%=*}
    youki[$name]=$(realpath "${arg#*=}")
    names+=("$name")
done

mkdir -p "$workdir"
cd "$workdir"

rootfs=${ROOTFS_DIR:-$workdir/rootfs}
if [[ -z ${ROOTFS_DIR:-} ]]; then
    rm -rf "$rootfs"
    mkdir -p "$rootfs"
    engine=${CONTAINER_ENGINE:-docker}
    cid=$("$engine" create busybox:1.37)
    "$engine" export "$cid" | tar -C "$rootfs" -xf -
    "$engine" rm "$cid" >/dev/null
fi
rootfs=$(realpath "$rootfs")

# Bundles share the rootfs through an absolute root.path.
make_bundle() {
    local dir=$1 filter=$2
    rm -rf "$dir"
    mkdir -p "$dir"
    (cd "$dir" && "${youki[${names[0]}]}" spec)
    jq --arg rootfs "$rootfs" \
        '.root.path = $rootfs | .process.terminal = false | '"$filter" \
        "$dir/config.json" >"$dir/config.json.new"
    mv "$dir/config.json.new" "$dir/config.json"
}

make_bundle bundle '.process.args = ["sh", "-c", "echo Hi, my PID is $$; echo Bye Bye"]'

# The idmap scenario bind-mounts a root-owned directory. Through the idmapped
# mount the probe file must appear as IDMAP_HOST_ID; through the plain bind
# mount it stays 0. Both bundles run the same command so only the mount differs.
idmap_src=$workdir/idmap-src
mkdir -p "$idmap_src"
touch "$idmap_src/probe"
chown -R 0:0 "$idmap_src"

probe_args='["sh", "-c", "stat -c %u:%g /idmap/probe"]'
make_bundle bundle-bind \
    ".process.args = $probe_args | .mounts += [{destination: \"/idmap\", type: \"bind\", source: \"$idmap_src\", options: [\"bind\"]}]"
make_bundle bundle-idmap \
    ".process.args = $probe_args | .mounts += [{destination: \"/idmap\", type: \"bind\", source: \"$idmap_src\", options: [\"bind\", \"idmap\"],
      uidMappings: [{containerID: 0, hostID: $IDMAP_HOST_ID, size: $IDMAP_SIZE}],
      gidMappings: [{containerID: 0, hostID: $IDMAP_HOST_ID, size: $IDMAP_SIZE}]}]"

run_once() {
    local name=$1 bundle=$2 id=smoke-$1-$2
    "${youki[$name]}" run -b "$bundle" "$id"
    "${youki[$name]}" delete -f "$id"
}

idmap_names=()
for name in "${names[@]}"; do
    run_once "$name" bundle >/dev/null

    if [[ $("${youki[$name]}" features | jq -r '.linux.mountExtensions.idmap.enabled // false') != true ]]; then
        echo "$name: idmapped mounts not supported, skipping the idmap scenario"
        continue
    fi

    got=$(run_once "$name" bundle-bind)
    [[ $got == 0:0 ]] || { echo "$name: bind mount probe is $got, want 0:0" >&2; exit 1; }
    got=$(run_once "$name" bundle-idmap)
    want=$IDMAP_HOST_ID:$IDMAP_HOST_ID
    [[ $got == "$want" ]] || { echo "$name: idmap mount probe is $got, want $want" >&2; exit 1; }
    idmap_names+=("$name")
done

bench() {
    local out=$1
    shift
    hyperfine \
        --shell=default \
        --output=pipe \
        --warmup "${WARMUP:-10}" \
        --min-runs "${MIN_RUNS:-100}" \
        --export-markdown "$out" \
        "$@"
}

# Container ids embed the bundle name so a leftover from one command never
# collides with another.
cmd() {
    local name=$1 bundle=$2 id=$1-$2
    echo "'${youki[$name]}' run -b $bundle $id && '${youki[$name]}' delete -f $id"
}

args=()
for name in "${names[@]}"; do
    args+=(--command-name "$name" "$(cmd "$name" bundle)")
done
bench result.md "${args[@]}"

rm -f result-idmap.md
if [[ ${#idmap_names[@]} -gt 0 ]]; then
    args=()
    for name in "${idmap_names[@]}"; do
        args+=(--command-name "$name bind" "$(cmd "$name" bundle-bind)")
        args+=(--command-name "$name idmap" "$(cmd "$name" bundle-idmap)")
    done
    bench result-idmap.md "${args[@]}"
fi
