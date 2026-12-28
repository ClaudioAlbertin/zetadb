#!/usr/bin/env bash
# Benchmarks on DigitalOcean: database servers and a load generator,
# created for a session and deleted after it. Droplets are billed per
# second while they exist, running or not, so nothing is left behind.
#
#   scripts/bench/do.sh session [targets...]  up, run, down; down also
#                                             when the run fails or is
#                                             interrupted. Creates three
#                                             database servers if a target
#                                             needs them, else one; runs
#                                             the three-node targets first,
#                                             then deletes servers 2 and 3
#                                             before the one-node targets
#                                             (results in two files)
#   scripts/bench/do.sh up [1|3]              create the servers: 1 or 3
#                                             database servers (default 3)
#   scripts/bench/do.sh run [targets...]      build for x86, copy the
#                                             binaries over, run
#                                             scripts/bench/run.sh there,
#                                             copy the results back
#                                             (default: zeta3 pgsync)
#   scripts/bench/do.sh shrink                delete database servers 2 and
#                                             3, keeping 1 and the load
#                                             generator
#   scripts/bench/do.sh down                  delete every droplet tagged
#                                             zeta-bench
#   scripts/bench/do.sh status                list them, with what they cost
#                                             an hour
#
# Needs doctl, authenticated once with `doctl auth init`: the API token
# stays in doctl's own configuration, outside the repository. The token
# needs only these custom scopes: account:read, droplet:create,
# droplet:read, droplet:delete, ssh_key:create, ssh_key:read, tag:create,
# tag:read, firewall:create and firewall:read.
#
# The first `up` also creates, and later ones reuse, what the servers need
# beyond themselves; all of it is free while no droplet runs:
#   - an SSH key for these servers only (~/.ssh/zeta-bench), registered
#     with DigitalOcean;
#   - a cloud firewall (zeta-bench) on every droplet tagged zeta-bench: SSH
#     from anywhere (key only), anything between the servers, nothing else
#     in. Docker's swarm ports and the unencrypted overlay network stay
#     closed to the internet.
#
# Settings:
#   DO_REGION       default fra1
#   DO_SIZE         the database servers, default s-4vcpu-8gb
#   DO_CLIENT_SIZE  the load generator, default s-4vcpu-8gb; if it limits a
#                   run (results report how late it sent requests), give
#                   it more
# and run.sh's settings (SETUPS, ROUNDS, WORKLOADS, ...), passed through,
# except ZETA_BIN, which works only locally. Its defaults take over an hour
# per target, during which the servers are billed.
# Each database container may use all but 1 GB of its server's memory and
# all its CPUs, except that TiKV (with three stores, the first) shares its server with its placement driver
# (1 CPU, 1 GB).
#
# Targets: every one of run.sh's, by name (not `all`). On one database server: zeta1, zeta1r,
# postgres, mariadb, redis, tikv, fdb and scylla1; on three: zeta3,
# zeta3x, zeta3r, zeta3p, zeta3mem, pgsync, galera3, tikv3 and scylla3.
#
# Before each target every server's fsync latency is measured, and across
# it the share of CPU time that the host gave to others (steal). They go to
# bench-results/<time>.servers.ndjson, next to the results, for each
# target that finishes.
set -euo pipefail
cd "$(dirname "$0")/../.."
# shellcheck source=remote/ssh.sh
source scripts/bench/remote/ssh.sh

TAG=zeta-bench
DO_REGION=${DO_REGION:-fra1}
DO_SIZE=${DO_SIZE:-s-4vcpu-8gb}
DO_CLIENT_SIZE=${DO_CLIENT_SIZE:-s-4vcpu-8gb}
# DigitalOcean's Docker image: Ubuntu 24.04 with Docker installed.
IMAGE=docker-20-04
SINGLE_TARGETS="zeta1 zeta1r postgres mariadb redis tikv fdb scylla1"
MULTI_TARGETS="zeta3 zeta3x zeta3r zeta3p zeta3mem pgsync galera3 tikv3 scylla3"
# Without debug information (scripts/build-linux.sh): the same code,
# a fifth of the upload.
BIN_AMD64="$PWD/target/linux-amd64/stripped"

die() {
  echo "$*" >&2
  exit 1
}

need_doctl() {
  command -v doctl >/dev/null || die "doctl is not installed: brew install doctl"
  doctl account get >/dev/null 2>&1 || die "doctl is not authenticated: doctl auth init"
}

check_targets() {
  local t
  for t in "$@"; do
    [[ " $SINGLE_TARGETS $MULTI_TARGETS " == *" $t "* ]] ||
      die "unknown target $t; the targets are: $SINGLE_TARGETS $MULTI_TARGETS"
  done
}

# Refuse settings that run.sh would, before anything is built or created.
check_settings() { # targets...
  # run.sh would look for its directory on servers that lack it.
  [ -z "${ZETA_BIN:-}" ] || die "ZETA_BIN works only with scripts/bench/run.sh, not on remote servers"
  CHECK_ONLY=1 scripts/bench/run.sh "$@"
}

# The firewall on every droplet tagged zeta-bench; created the first time.
firewall() {
  doctl compute firewall list --format Name --no-header | grep -qx $TAG && return
  # A firewall names only tags that exist.
  doctl compute tag create $TAG >/dev/null
  local any="address:0.0.0.0/0,address:::/0"
  doctl compute firewall create --name $TAG --tag-names $TAG \
    --inbound-rules "protocol:tcp,ports:22,$any protocol:tcp,ports:all,tag:$TAG protocol:udp,ports:all,tag:$TAG protocol:icmp,tag:$TAG" \
    --outbound-rules "protocol:tcp,ports:all,$any protocol:udp,ports:all,$any protocol:icmp,$any" >/dev/null
}

droplets() {
  doctl compute droplet list --tag-name $TAG --format ID --no-header
}

# The SSH key's fingerprint, as DigitalOcean shows it; creates and
# registers the key the first time.
ssh_key() {
  [ -f "$BENCH_KEY" ] || ssh-keygen -q -t ed25519 -N '' -C zeta-bench -f "$BENCH_KEY"
  local fp
  fp=$(ssh-keygen -E md5 -lf "$BENCH_KEY.pub" | awk '{ sub(/^MD5:/, "", $2); print $2 }')
  if ! doctl compute ssh-key list --format FingerPrint --no-header | grep -qx "$fp"; then
    doctl compute ssh-key import zeta-bench --public-key-file "$BENCH_KEY.pub" >/dev/null
  fi
  echo "$fp"
}

up() {
  local n=${1:-3}
  [[ $n == 1 || $n == 3 ]] || die "up takes 1 or 3 database servers, not $n"
  need_doctl
  [ -z "$(droplets)" ] || die "droplets tagged $TAG exist already; delete them with: $0 down"
  local fp init
  fp=$(ssh_key)
  firewall
  mkdir -p "$BENCH_REMOTE"
  rm -f "$BENCH_REMOTE/hosts" "$BENCH_REMOTE/known_hosts"
  init="$BENCH_REMOTE/cloud-init.sh"
  # The image turns on Ubuntu's firewall, which would block the swarm's
  # ports between the servers; the cloud firewall guards them instead.
  # rsync is installed only if the image lacks it; a fresh droplet's own
  # apt jobs may hold the lock for a while.
  printf '%s\n' '#!/bin/sh' 'export DEBIAN_FRONTEND=noninteractive' \
    'ufw disable || true' \
    'command -v rsync >/dev/null && exit 0' \
    'for i in $(seq 1 30); do' \
    '  apt-get -o DPkg::Lock::Timeout=300 update -q &&' \
    '    apt-get -o DPkg::Lock::Timeout=300 install -y -q rsync && exit 0' \
    '  sleep 10' 'done' 'exit 1' >"$init"
  echo "creating $n x $DO_SIZE and 1 x $DO_CLIENT_SIZE in $DO_REGION; billed until: $0 down"
  # Without --wait each create returns as soon as DigitalOcean has the
  # droplets, so an interrupt leaves none that `down` cannot find by tag.
  local common=(--tag-name $TAG --region "$DO_REGION" --image "$IMAGE" --ssh-keys "$fp"
    --user-data-file "$init")
  local i dbs=()
  for i in $(seq 1 "$n"); do dbs+=("zeta-bench-db$i"); done
  doctl compute droplet create "${dbs[@]}" --size "$DO_SIZE" "${common[@]}" >/dev/null
  doctl compute droplet create zeta-bench-client --size "$DO_CLIENT_SIZE" "${common[@]}" >/dev/null
  for _ in $(seq 1 60); do
    [ "$(doctl compute droplet list --tag-name $TAG --format Status --no-header | grep -cx active)" = $((n + 1)) ] &&
      break
    sleep 5
  done
  doctl compute droplet list --tag-name $TAG --format Name,PublicIPv4,PrivateIPv4 --no-header |
    sed 's/^zeta-bench-//' >"$BENCH_REMOTE/hosts"
  [ "$(wc -l <"$BENCH_REMOTE/hosts")" -eq $((n + 1)) ] ||
    die "expected $((n + 1)) droplets, found: $(cat "$BENCH_REMOTE/hosts")"

  local h
  for h in $(all_hosts); do
    for _ in $(seq 1 60); do
      remote "$h" true 2>/dev/null && break
      sleep 5
    done
    # Exit 2 is "done, with warnings", which an image's own setup may
    # cause; the checks below say whether what we need is there.
    local rc=0
    remote "$h" cloud-init status --wait >/dev/null || rc=$?
    if [[ $rc != 0 && $rc != 2 ]]; then
      remote "$h" sh -c 'cloud-init status --long; tail -20 /var/log/cloud-init-output.log' >&2 || true
      die "setting up $h failed"
    fi
    remote "$h" docker version >/dev/null || die "docker is missing on $h"
    remote "$h" rsync --version >/dev/null || die "rsync is missing on $h"
    remote "$h" python3 --version >/dev/null || die "python3 is missing on $h"
    remote "$h" sh -c '! ufw status 2>/dev/null | grep -q "Status: active"' || die "ufw is still on on $h"
  done

  # One swarm, over the private network, for the overlay network the
  # containers share.
  local client cpriv token
  client=$(host_ip client)
  cpriv=$(host_ip client private)
  remote "$client" docker swarm init --advertise-addr "$cpriv" --listen-addr "$cpriv:2377" >/dev/null
  token=$(remote "$client" docker swarm join-token -q worker)
  for i in $(seq 1 "$n"); do
    r=db$i
    remote "$(host_ip $r)" docker swarm join --token "$token" --advertise-addr "$(host_ip $r private)" \
      --listen-addr "$(host_ip $r private):2377" "$cpriv:2377" >/dev/null
  done
  remote "$client" docker network create -d overlay --attachable zeta-bench >/dev/null
  echo "up:"
  cat "$BENCH_REMOTE/hosts"
}

run() {
  [ -s "$BENCH_REMOTE/hosts" ] || die "no servers; create them with: $0 up"
  [ $# -gt 0 ] || set -- zeta3 pgsync
  check_targets "$@"
  check_settings "$@"
  local t
  for t in "$@"; do
    [[ " $SINGLE_TARGETS " == *" $t "* || -n "$(host_ip db3)" ]] || die "$t needs three database servers: $0 up 3"
  done
  [ "${BUILD:-1}" = 0 ] || PLATFORM=linux/amd64 scripts/build-linux.sh
  # Each server gets only what it runs, compressed: the binaries carry
  # debug information and the upload is the slow part.
  local h files pids=()
  for h in $(all_hosts); do
    remote "$h" mkdir -p "$BIN_AMD64" "$PWD/bench-results"
    if [ "$h" = "$(host_ip client)" ]; then
      files=("$BIN_AMD64"/zeta-bench "$BIN_AMD64"/libfdb_c.so)
    else
      files=("$BIN_AMD64"/zeta-server)
    fi
    rsync -az -e "ssh ${SSH_OPTS[*]}" "${files[@]}" "root@$h:$BIN_AMD64/" &
    pids+=($!)
  done
  # A server left with an earlier build would run under this one's name.
  for h in "${pids[@]}"; do
    wait "$h" || die "copying the binaries to the servers failed"
  done
  local db client cpus mem ccpus rc=0
  db=$(host_ip db1)
  client=$(host_ip client)
  cpus=$(remote "$db" nproc)
  mem=$(($(remote "$db" awk '/MemTotal/ { print int($2 / 1024) }' /proc/meminfo) - 1024))m
  ccpus=$(remote "$client" nproc)
  BENCH_REMOTE=$BENCH_REMOTE BIN=$BIN_AMD64 CPUS=$cpus MEM=$mem CLIENT_CPUS=$ccpus BUILD=0 \
    scripts/bench/run.sh "$@" || rc=$?
  mkdir -p bench-results
  rsync -a -e "ssh ${SSH_OPTS[*]}" --include='*.jsonl' --exclude='*' \
    "root@$client:$PWD/bench-results/" bench-results/ || true
  return $rc
}

# Delete database servers 2 and 3, once only one-node targets are left.
shrink() {
  local r h gone=()
  for r in db2 db3; do
    h=$(host_ip $r)
    [ -n "$h" ] || continue
    ssh "${SSH_OPTS[@]}" -O exit "root@$h" 2>/dev/null || true
    gone+=("zeta-bench-$r")
  done
  [ ${#gone[@]} -gt 0 ] || return 0
  doctl compute droplet delete "${gone[@]}" --force
  awk '$1 != "db2" && $1 != "db3"' "$BENCH_REMOTE/hosts" >"$BENCH_REMOTE/hosts.new"
  mv "$BENCH_REMOTE/hosts.new" "$BENCH_REMOTE/hosts"
  echo "deleted ${gone[*]}; the one-node targets need only db1"
}

down() {
  need_doctl
  # Close SSH's shared connections; a later server may get the same address.
  if [ -s "$BENCH_REMOTE/hosts" ]; then
    for h in $(all_hosts); do ssh "${SSH_OPTS[@]}" -O exit "root@$h" 2>/dev/null || true; done
  fi
  rm -f "$BENCH_REMOTE"/ssh-*
  if [ -n "$(droplets)" ]; then
    doctl compute droplet delete --tag-name $TAG --force
  fi
  for _ in $(seq 1 30); do
    [ -z "$(droplets)" ] && break
    sleep 2
  done
  [ -z "$(droplets)" ] || die "droplets tagged $TAG are still there: $0 status"
  rm -f "$BENCH_REMOTE/hosts"
  echo "down: no droplets tagged $TAG"
}

status() {
  need_doctl
  doctl compute droplet list --tag-name $TAG -o json | python3 -c '
import json, sys
ds = json.load(sys.stdin) or []
for d in ds:
    print(d["name"], d["size_slug"], d["region"]["slug"], d["status"], "since", d["created_at"],
          "$%s/h" % d["size"]["price_hourly"])
print("%d droplets, together $%.4f an hour" % (len(ds), sum(d["size"]["price_hourly"] for d in ds)))'
}

session() {
  [ $# -gt 0 ] || set -- zeta3 pgsync
  check_targets "$@"
  check_settings "$@"
  need_doctl
  # Never delete droplets this session did not create.
  [ -z "$(droplets)" ] || die "droplets tagged $TAG exist already; delete them with: $0 down"
  # Build before any droplet exists: an emulated x86 build takes a while.
  [ "${BUILD:-1}" = 0 ] || PLATFORM=linux/amd64 scripts/build-linux.sh
  export BUILD=0
  local t multi=() single=()
  for t in "$@"; do
    if [[ " $SINGLE_TARGETS " == *" $t "* ]]; then single+=("$t"); else multi+=("$t"); fi
  done
  trap down EXIT
  if [ ${#multi[@]} -eq 0 ]; then
    up 1
    run "${single[@]}"
    return
  fi
  up 3
  # A failure among the three-node targets must not cost the results of the
  # others. Not `|| rc=$?`, under which run would go on after an error.
  local rc
  set +e
  (set -e; run "${multi[@]}")
  rc=$?
  set -e
  [ $rc != 130 ] || exit 130 # interrupted
  if [ ${#single[@]} -gt 0 ]; then
    shrink
    run "${single[@]}"
  fi
  return $rc
}

cmd=${1:-}
shift || true
case $cmd in
  up | run | shrink | down | status | session) "$cmd" "$@" ;;
  *) awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; exit 2 ;;
esac
