# TiKV v8.5.4, driven through its transactional API, as TiDB uses it. It
# syncs its Raft log on every write by default. No W7.
#
# tikv   one store, one replica.
# tikv3  three stores, three replicas: a write is acknowledged once two of
#        the three have it in their synced Raft log. PD starts with every
#        region's leader on one store and moves leaders as it sees fit.
#
# Both have one placement driver (PD) on 1 CPU and 1 GiB, beside the stores'
# own limits. It hands out timestamps and places regions, and holds no
# records. A production cluster runs three; losing it is not measured here.

TIKV_VERSION=v8.5.4

tikv_pd_ctl() {
  docker exec zeta-pd /pd-ctl -u http://127.0.0.1:2379 "$@" 2>&1
}

# Whether all stores are up and hold every region: tikv_ready STORES. The
# output is checked and not the exit status: pd-ctl exits with 0 even when PD
# refuses a command.
tikv_ready() {
  local kind stores regions
  [[ $(tikv_pd_ctl config show replication) == *"\"max-replicas\": $1,"* ]] || return 1
  stores=$(tikv_pd_ctl store)
  [ "$(grep -c '"state_name": "Up"' <<<"$stores")" = "$1" ] || return 1
  # With as many replicas as stores, each store holds every region. The
  # checks below find nothing either while PD has yet to look at a region.
  regions=$(tikv_pd_ctl region | sed -n 's/^{"count":\([1-9][0-9]*\),.*/\1/p')
  [ -n "$regions" ] || return 1
  [ "$(grep -c "\"region_count\": $regions," <<<"$stores")" = "$1" ] || return 1
  # Regions with too few or too many replicas, or with one that is still
  # catching up or does not vote yet.
  for kind in miss-peer extra-peer pending-peer learner-peer; do
    [[ $(tikv_pd_ctl region check $kind) == *'"count":0,'* ]] || return 1
  done
}

# PD, then one store per name, with as many replicas as stores.
start_tikv() { # names...
  local n
  # The replica count is in PD's configuration file, since PD has no flag
  # for it and refuses to change it before the first store has joined.
  docker run -d --name zeta-pd --label "$TAG" --network $NET --cpus 1 --memory 1g -v "$(vol zeta-pd-data)":/data \
    --entrypoint sh pingcap/pd:$TIKV_VERSION -c "
      printf '[replication]\nmax-replicas = $#\n' >/pd.toml
      exec /pd-server --config=/pd.toml --name=pd --data-dir=/data --client-urls=http://0.0.0.0:2379 \
        --advertise-client-urls=http://zeta-pd:2379 --peer-urls=http://0.0.0.0:2380 \
        --advertise-peer-urls=http://zeta-pd:2380 --initial-cluster=pd=http://zeta-pd:2380" >/dev/null
  sleep 3
  for n in "$@"; do
    node "$n" -v "$(vol "$n-data")":/data pingcap/tikv:$TIKV_VERSION \
      --addr=0.0.0.0:20160 --advertise-addr="$n:20160" --status-addr=0.0.0.0:20180 --data-dir=/data \
      --pd=zeta-pd:2379
  done
  wait_for 120 "TiKV to have $# replica(s) of every region" tikv_ready $#
  echo "tikv: $# store(s) up, max-replicas $#, every region fully replicated"
}

run_tikv() {
  echo "== TiKV, 1 store"
  start_tikv zeta-tikv
  run_bench tikv tikv-1store --url zeta-pd:2379
  stop zeta-tikv zeta-pd
}

run_tikv3() {
  echo "== TiKV, 3 stores"
  start_tikv zeta-tikv1 zeta-tikv2 zeta-tikv3
  run_bench tikv tikv-3store --nodes 3 --url zeta-pd:2379
  stop zeta-tikv1 zeta-tikv2 zeta-tikv3 zeta-pd
}
