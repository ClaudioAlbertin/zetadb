# FoundationDB (FDB_VERSION, default 7.4.11; scripts/build-linux.sh takes
# the client library from the same image). One node with one fdbserver
# process per core, as each uses at most one; `single` redundancy, `ssd`
# storage engine: it commits only after its transaction log is fsynced,
# which is its default and cannot be switched off.

export FDB_VERSION=${FDB_VERSION:-7.4.11}

# Not `status | grep -q`: grep stops reading at the first match, and under
# pipefail fdbcli's broken pipe would fail the check.
fdb_ready() {
  [[ $(docker exec zeta-fdb fdbcli -C /var/fdb/fdb.cluster --exec status) == *"Replication health"* ]]
}

run_fdb() {
  local n mem cache
  n=$(cores "$CPUS")
  # The processes share 1 GiB of page cache (Zeta gets --cache-mb 1024). Each
  # may use all of the node's memory, which the container caps: they need
  # unequal shares, and one that exceeds its own limit exits.
  mem=$(mebibytes "$MEM")
  cache=$((1024 / n))
  echo "== FoundationDB $FDB_VERSION, 1 node, $n processes"
  # The first process is the coordinator; the cluster gives all of them
  # their roles. No replicas to keep, so redundancy is `single`; the `ssd`
  # engine is the B-tree one meant for durable data. The image's own start
  # script, minus its fixed memory defaults. The node stops if any process
  # does.
  node zeta-fdb -v "$(vol zeta-fdb-data)":/var/fdb/data --entrypoint bash "foundationdb/foundationdb:$FDB_VERSION" -c '
      ip=$(hostname -i | awk "{print \$1}")
      echo "docker:docker@$ip:4500" > /var/fdb/fdb.cluster
      for port in $(seq 4500 $((4500 + '"$n"' - 1))); do
        fdbserver --cluster-file /var/fdb/fdb.cluster --listen-address "0.0.0.0:$port" --public-address "$ip:$port" \
          --datadir "/var/fdb/data/$port" --logdir /var/fdb/logs --memory '"$mem"'MiB --cache-memory '"$cache"'MiB \
          --knob_disable_posix_kernel_aio=1 &
      done
      wait -n'
  sleep 3
  docker exec zeta-fdb fdbcli -C /var/fdb/fdb.cluster --exec "configure new single ssd" >/dev/null
  wait_for 60 "foundationdb" fdb_ready
  docker exec zeta-fdb cat /var/fdb/fdb.cluster | client_file fdb.cluster
  # The client library does its network work on one thread, which would
  # hold the load generator to one core. For more threads it has to be
  # loaded a second time, from a copy.
  client_file libfdb_c_ext.so <"$CLIENT_BIN/libfdb_c.so"
  CLIENT_ENV=(-e FDB_NETWORK_OPTION_EXTERNAL_CLIENT_LIBRARY=/client/libfdb_c_ext.so
    -e "FDB_NETWORK_OPTION_CLIENT_THREADS_PER_VERSION=$(cores "$CLIENT_CPUS")")
  run_bench fdb fdb-1node --url /client/fdb.cluster
  CLIENT_ENV=()
  stop zeta-fdb
}
