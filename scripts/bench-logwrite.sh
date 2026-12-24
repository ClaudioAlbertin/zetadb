#!/usr/bin/env bash
# Raft log write-path prototypes (bench/logwrite) on the local Linux VM.
# Build first:
#   docker run --rm -v "$PWD":/src -w /src/bench/logwrite \
#     -e CARGO_TARGET_DIR=/src/bench/logwrite/target/linux rust:<toolchain>-bookworm \
#     cargo build --release
# Usage: scripts/bench-logwrite.sh [rounds] [secs] [configs] [loads]
#   configs: setup:mode,... where setup is
#     btrfs  the log in a file on the VM's btrfs volume (as Zeta runs here)
#     ext4   the log in a file on ext4 (a loop device over a file on the volume)
#     raw    the log on a raw loop device, background writes on the ext4 one
#   loads: rate:background-MB/s,...
#
# One privileged container holds the loop devices; each run is its own
# `docker exec`, rounds interleaved. Builds and tests share this machine
# (natively and in the VM), so before each run the script waits until both
# the macOS host and the VM are quiet, and records whether they still were
# after it. A total write budget stops the matrix.
set -euo pipefail
cd "$(dirname "$0")/.."
rounds=${1:-3}
secs=${2:-4}
configs=${3:-btrfs:buffered,ext4:buffered,ext4:direct-pad,raw:direct-pad,raw:direct-pipe}
loads=${4:-10000:0,10000:40,2000:40}
binary=${LOGWRITE_BINARY:-"$PWD/bench/logwrite/target/linux/release/logwrite"}
out=${LOGWRITE_RESULTS:-"bench-results/logwrite-$(date -u +%Y%m%d-%H%M%S).jsonl"}
budget=${LOGWRITE_BUDGET:-$((30 << 30))}
[[ -x "$binary" && ! -e "$out" ]]
name="zeta-logwrite-$$"
volume="$name"
docker volume create "$volume" >/dev/null
cleanup() {
  docker exec "$name" bash -c 'umount /mnt/ext4; for l in $(losetup -a | grep -E "\((/data)?/(ext4|raw)\.img\)" | cut -d: -f1); do losetup -d "$l"; done' >/dev/null 2>&1 || true
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker volume rm "$volume" >/dev/null 2>&1 || true
}
trap cleanup EXIT
commit=$(git rev-parse --short HEAD)

# Host: no build or test process using CPU, and under 2 MB/s on disk0.
host_quiet() {
  local busy mbps
  busy=$(ps -Ao pcpu=,command= | awk '$1 > 2 && /cargo|rustc|clippy|nextest|\/target\/(debug|release|quick)\//' | wc -l)
  mbps=$(iostat -d -w 1 -c 2 disk0 | tail -1 | awk '{print $3}')
  (( busy == 0 )) && awk -v m="$mbps" 'BEGIN { exit !(m < 2) }'
}
# VM: under 1 MB/s of disk writes and 5% CPU over a second.
vm_quiet() {
  docker exec "$name" bash -c '
    d() { awk "{printf \"%.0f\\n\", \$7 * 512}" /sys/block/vdb/stat; }
    c() { awk "/^cpu /{printf \"%.0f %.0f\\n\", \$2+\$3+\$4+\$7+\$8, \$2+\$3+\$4+\$5+\$6+\$7+\$8}" /proc/stat; }
    d0=$(d); c0=($(c)); sleep 1; d1=$(d); c1=($(c))
    (( d1 - d0 < 1000000 && (c1[0]-c0[0]) * 100 / (c1[1]-c0[1]+1) < 5 ))'
}
quiet() { host_quiet && vm_quiet; }
wait_quiet() {
  for _ in $(seq 1 600); do quiet && return 0; sleep 2; done
  return 1
}
disk_bytes() { docker exec "$name" awk '{printf "%.0f\n", $7 * 512}' /sys/block/vdb/stat; }

docker run -d --name "$name" --privileged --cpus 4 -v "$volume":/data \
  -v "$binary":/bin/logwrite:ro debian:bookworm-slim sleep infinity >/dev/null
read -r ext raw < <(docker exec "$name" bash -c '
set -euo pipefail
for l in $(losetup -a | grep -E "\((/data)?/(ext4|raw)\.img\)" | cut -d: -f1); do losetup -d "$l"; done
fallocate -l 640M /data/ext4.img
fallocate -l 96M /data/raw.img
ext=$(losetup --direct-io=on -f --show /data/ext4.img)
raw=$(losetup --direct-io=on -f --show /data/raw.img)
mkfs.ext4 -q -E nodiscard "$ext"
mkdir -p /mnt/ext4 && mount -o noatime "$ext" /mnt/ext4
dd if=/dev/zero of="$raw" bs=1M count=96 oflag=direct status=none
sync
echo "$ext $raw"')
start=$(disk_bytes)
echo "{\"phase\":\"config\",\"rounds\":$rounds,\"secs\":$secs,\"commit\":\"$commit\",\"configs\":\"$configs\",\"loads\":\"$loads\"}" | tee -a "$out"
for round in $(seq 1 "$rounds"); do
  for load in ${loads//,/ }; do
    rate=${load%%:*}; bg=${load#*:}
    for cfg in ${configs//,/ }; do
      setup=${cfg%%:*}; mode=${cfg#*:}
      case $setup in
        btrfs) dir=/data/log; dev=vdb; bgdir=/data/bg ;;
        ext4) dir=/mnt/ext4/log; dev=${ext#/dev/}; bgdir=/mnt/ext4/bg ;;
        raw) dir=$raw; dev=${raw#/dev/}; bgdir=/mnt/ext4/bg ;;
      esac
      if (( $(disk_bytes) - start > budget )); then
        echo "{\"phase\":\"stopped\",\"reason\":\"write budget\"}" | tee -a "$out"; exit 0
      fi
      qb=true; wait_quiet || qb=false
      line=$(docker exec -e BG_DIR=$bgdir -e DISK=vdb "$name" /bin/logwrite "$mode" "$dir" "$secs" 0 "$rate" 1200 4 "$bg" 2147483648 "$dev" || echo "{\"error\":\"exit $?\"}")
      docker exec "$name" sync
      qa=true; quiet || qa=false
      echo "{\"setup\":\"$setup\",\"round\":$round,\"quiet_before\":$qb,\"quiet_after\":$qa,${line#\{}" | tee -a "$out"
    done
  done
done
echo "{\"phase\":\"done\",\"disk_write_bytes\":$(( $(disk_bytes) - start ))}" | tee -a "$out"
