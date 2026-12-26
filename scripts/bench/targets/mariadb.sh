# MariaDB (MARIA_VERSION, default 11.8). See research/mariadb.md.
#
# mariadb  one node, tables in InnoDB (a B-tree, the default engine).
# galera3  (on request) three nodes in a Galera cluster, InnoDB on each. A
#          commit returns once every node has received and certified it
#          and the node that took it has flushed it; the others write it
#          to disk later. It survives losing one machine, like a Raft
#          majority, but the other copies are in memory, not yet on disk,
#          when the client hears back: a weaker promise than pgsync or
#          Zeta make.
#
# Each node flushes InnoDB's redo log on every commit
# (innodb_flush_log_at_trx_commit=1), and gets a 512 MiB buffer pool like
# Postgres's shared buffers and a 128 MiB redo log, matching Postgres's
# max_wal_size. Transfers and orders are interactive
# transactions; nothing runs in a stored procedure.

MARIA_IMG=mariadb:${MARIA_VERSION:-11.8}
MARIA_URL="mysql://root:mariadb@zeta-maria:3306/zeta"
MARIA_ARGS=(--max-connections=300 --innodb-buffer-pool-size=512M --innodb-log-file-size=128M
  --innodb-flush-log-at-trx-commit=1)

start_maria() { # name, extra server flags...
  local name=$1
  shift
  node "$name" -v "$(vol "$name-data")":/var/lib/mysql -e MARIADB_ROOT_PASSWORD=mariadb -e MARIADB_DATABASE=zeta \
    "$MARIA_IMG" "${MARIA_ARGS[@]}" "$@"
}

# Ready once the real server, not the entrypoint's temporary one, accepts
# connections with InnoDB started.
maria_up() {
  wait_for 120 "$1 to start" docker exec "$1" healthcheck.sh --connect --innodb_initialized
}

run_mariadb() {
  echo "== MariaDB (InnoDB), 1 node"
  start_maria zeta-maria
  maria_up zeta-maria
  sleep 2
  run_bench mariadb mariadb-innodb-1node --url "$MARIA_URL"
  stop zeta-maria
}


galera_of_three() {
  [ "$(docker exec zeta-maria mariadb -uroot -pmariadb -N -e "show status like 'wsrep_cluster_size'" | cut -f2)" = 3 ]
}

run_galera3() {
  echo "== MariaDB (InnoDB), 3-node Galera cluster"
  local galera=(--wsrep-on=ON --wsrep-provider=/usr/lib/galera/libgalera_smm.so
    --wsrep-cluster-address=gcomm://zeta-maria,zeta-maria2,zeta-maria3 --binlog-format=ROW
    --innodb-autoinc-lock-mode=2 --wsrep-sst-method=mariabackup --wsrep-sst-auth=root:mariadb)
  # Each names its own address: on remote servers a container also has an
  # interface that the other servers cannot reach.
  # The first node starts the cluster; the others join it and copy its data.
  start_maria zeta-maria "${galera[@]}" --wsrep-node-name=n1 --wsrep-node-address=zeta-maria --wsrep-new-cluster
  maria_up zeta-maria
  for i in 2 3; do
    start_maria "zeta-maria$i" "${galera[@]}" --wsrep-node-name="n$i" \
      --wsrep-node-address="zeta-maria$i"
  done
  wait_for 120 "the Galera cluster to reach 3 nodes" galera_of_three
  sleep 2
  run_bench mariadb galera-innodb-3node --url "$MARIA_URL"
  stop zeta-maria zeta-maria2 zeta-maria3
}
