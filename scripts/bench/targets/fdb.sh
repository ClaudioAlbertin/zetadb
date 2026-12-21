# FoundationDB (FDB_VERSION, default 7.4.11; scripts/build-linux.sh takes
# the client library from the same image). One fdbserver process, `single`
# redundancy, `ssd` storage engine: it commits only after its transaction
# log is fsynced, which is its default and cannot be switched off. No W7.

export FDB_VERSION=${FDB_VERSION:-7.4.11}

# Not `status | grep -q`: grep stops reading at the first match, and under
# pipefail fdbcli's broken pipe would fail the check.
fdb_ready() {
  [[ $(docker exec zeta-fdb fdbcli -C /var/fdb/fdb.cluster --exec status) == *"Replication health"* ]]
}

run_fdb() {
  echo "== FoundationDB $FDB_VERSION, 1 process"
  # One fdbserver (one core, like every FDB process) holding every role, 1 GiB
  # of page cache (Zeta gets --cache-mb 1024) inside the 2 GiB limit. It has
  # no replicas to keep, so redundancy is `single`; the `ssd` engine is the
  # B-tree one meant for durable data. The image's own start script, minus
  # its fixed memory defaults.
  node zeta-fdb -v "$(vol zeta-fdb-data)":/var/fdb/data --entrypoint bash "foundationdb/foundationdb:$FDB_VERSION" -c '
      ip=$(hostname -i | awk "{print \$1}")
      echo "docker:docker@$ip:4500" > /var/fdb/fdb.cluster
      exec fdbserver --cluster-file /var/fdb/fdb.cluster --listen-address 0.0.0.0:4500 --public-address "$ip:4500" \
        --datadir /var/fdb/data --logdir /var/fdb/logs --memory 2GiB --cache-memory 1GiB \
        --knob_disable_posix_kernel_aio=1'
  sleep 3
  docker exec zeta-fdb fdbcli -C /var/fdb/fdb.cluster --exec "configure new single ssd" >/dev/null
  wait_for 60 "foundationdb" fdb_ready
  FDB_DIR=$(mktemp -d)
  docker cp zeta-fdb:/var/fdb/fdb.cluster "$FDB_DIR/fdb.cluster"
  run_bench fdb fdb-1process --url /fdb/fdb.cluster
  stop zeta-fdb
  rm -rf "$FDB_DIR"
  FDB_DIR=
}
