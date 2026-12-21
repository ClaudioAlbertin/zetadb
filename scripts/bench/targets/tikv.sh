# TiKV v8.5.4: one store, plus PD on 1 CPU. It syncs its Raft log on every
# write by default and is driven through its transactional API, as TiDB
# uses it. No W7.

run_tikv() {
  echo "== TiKV, 1 store"
  docker run -d --name zeta-pd --label "$TAG" --network $NET --cpus 1 --memory 1g -v "$(vol zeta-pd-data)":/data \
    pingcap/pd:v8.5.4 --name=pd --data-dir=/data --client-urls=http://0.0.0.0:2379 \
    --advertise-client-urls=http://zeta-pd:2379 --peer-urls=http://0.0.0.0:2380 \
    --advertise-peer-urls=http://zeta-pd:2380 --initial-cluster=pd=http://zeta-pd:2380 >/dev/null
  sleep 3
  docker exec zeta-pd /pd-ctl -u http://127.0.0.1:2379 config set max-replicas 1 >/dev/null
  node zeta-tikv -v "$(vol zeta-tikv-data)":/data pingcap/tikv:v8.5.4 \
    --addr=0.0.0.0:20160 --advertise-addr=zeta-tikv:20160 --status-addr=0.0.0.0:20180 --data-dir=/data \
    --pd=zeta-pd:2379
  sleep 10
  run_bench tikv tikv-1store --url zeta-pd:2379
  stop zeta-tikv zeta-pd
}
