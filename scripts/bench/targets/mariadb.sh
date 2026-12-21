# MariaDB (MARIA_VERSION, default 11.8). See research/mariadb.md.
#
# mariadb  one node, tables in InnoDB (a B-tree, the default engine).
# myrocks  one node, tables in MyRocks (RocksDB, an LSM tree like Zeta's).
#          It comes from MariaDB's own package, added to the official
#          image, which does not include it. It runs READ COMMITTED, the
#          isolation MyRocks recommends: under REPEATABLE READ it fails an
#          update whose row changed since the statement's snapshot instead
#          of re-reading it as InnoDB does, which would turn W7z's hot
#          accounts into errors.
# galera3  (on request) three nodes in a Galera cluster, InnoDB on each. A
#          commit returns once every node has received and certified it
#          and the node that took it has flushed it; the others write it
#          to disk later. It survives losing one machine, like a Raft
#          majority, but the other copies are in memory, not yet on disk,
#          when the client hears back: a weaker promise than pgsync or
#          Zeta make. MyRocks does not run under Galera.
#
# Each flushes its log on every commit: InnoDB's redo log
# (innodb_flush_log_at_trx_commit=1), MyRocks's write-ahead log
# (rocksdb_flush_log_at_trx_commit=1). Each gets a 512 MiB cache like
# Postgres's shared buffers, and InnoDB a 128 MiB redo log, matching
# Postgres's max_wal_size. A W7 transfer is one stored-procedure call, a
# single round trip like Postgres's single statement.

MARIA_IMG=mariadb:${MARIA_VERSION:-11.8}
MARIA_URL="mysql://root:mariadb@zeta-maria:3306/zeta"
MARIA_ARGS=(--max-connections=300 --innodb-buffer-pool-size=512M --innodb-log-file-size=128M
  --innodb-flush-log-at-trx-commit=1)

start_maria() { # name, image, extra server flags...
  local name=$1 img=$2
  shift 2
  node "$name" -v "$(vol "$name-data")":/var/lib/mysql -e MARIADB_ROOT_PASSWORD=mariadb -e MARIADB_DATABASE=zeta \
    "$img" "${MARIA_ARGS[@]}" "$@"
}

# Ready once the real server, not the entrypoint's temporary one, accepts
# connections with InnoDB started.
maria_up() {
  wait_for 120 "$1 to start" docker exec "$1" healthcheck.sh --connect --innodb_initialized
}

run_mariadb() {
  echo "== MariaDB (InnoDB), 1 node"
  start_maria zeta-maria "$MARIA_IMG"
  maria_up zeta-maria
  sleep 2
  run_bench mariadb mariadb-innodb-1node --url "$MARIA_URL" --maria-engine InnoDB
  stop zeta-maria
}

run_myrocks() {
  echo "== MariaDB (MyRocks), 1 node"
  # The package's own config may load the plugin already; this one file
  # loads it exactly once, whatever the package ships.
  printf '%s\n' "FROM $MARIA_IMG" \
    "RUN apt-get update && apt-get install -y --no-install-recommends mariadb-plugin-rocksdb && rm -rf /var/lib/apt/lists/*" \
    "RUN rm -f /etc/mysql/mariadb.conf.d/*rocksdb*.cnf && printf '[mariadb]\\nplugin-load-add=ha_rocksdb.so\\n' > /etc/mysql/mariadb.conf.d/zz-rocksdb.cnf" \
    | docker build -q -t zeta-mariadb-rocks - >/dev/null
  start_maria zeta-maria zeta-mariadb-rocks --rocksdb-block-cache-size=512M --rocksdb-flush-log-at-trx-commit=1 \
    --transaction-isolation=READ-COMMITTED
  maria_up zeta-maria
  sleep 2
  run_bench mariadb mariadb-myrocks-1node --url "$MARIA_URL" --maria-engine RocksDB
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
  # The first node starts the cluster; the others join it and copy its data.
  start_maria zeta-maria "$MARIA_IMG" "${galera[@]}" --wsrep-node-name=n1 --wsrep-new-cluster
  maria_up zeta-maria
  for i in 2 3; do
    start_maria "zeta-maria$i" "$MARIA_IMG" "${galera[@]}" --wsrep-node-name="n$i"
  done
  wait_for 120 "the Galera cluster to reach 3 nodes" galera_of_three
  sleep 2
  run_bench mariadb galera-innodb-3node --url "$MARIA_URL" --maria-engine InnoDB
  stop zeta-maria zeta-maria2 zeta-maria3
}
