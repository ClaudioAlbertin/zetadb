# Postgres 17.
#
# postgres  one node, synchronous_commit=on: a commit returns once its WAL
#           is fsynced.
# pgsync    Postgres shaped like three Zeta nodes: a primary and two
#           standbys with quorum commit (synchronous_standby_names =
#           'ANY 1 (...)'), so a commit waits until two of the three copies
#           are flushed, as a Raft majority. Losing a machine loses no
#           acknowledged write.
#
# Postgres checkpoints as often as Zeta: about every 64 MiB of WAL
# (max_wal_size 128MB with checkpoint_completion_target 0.9; Zeta
# checkpoints every 64 MiB of log), so both bound crash recovery alike and
# both write their table data during a run. With its defaults (1 GB, 5
# minutes) a 20 s run ends before Postgres writes a single table page,
# leaving that cost out of its numbers (E-0091, T-036). PG_DEFAULTS=1 runs
# Postgres with its defaults instead. Shared buffers are 512 MB.

if [ -n "${PG_DEFAULTS:-}" ]; then
  PG_CKPT=()
else
  PG_CKPT=(-c max_wal_size=128MB -c checkpoint_completion_target=0.9)
fi
# W8 with its other ways of placing an order, which lock no rows.
pg_variants() { # label
  local style
  for style in serializable advisory; do
    run_variant postgres "$1-$style" w8 --order-style $style --url "$PG_URL"
  done
}

PG_URL="host=zeta-pg user=postgres password=postgres dbname=postgres"

start_pg_primary() {
  node zeta-pg -v "$(vol zeta-pg-data)":/var/lib/postgresql/data -e POSTGRES_PASSWORD=postgres postgres:17 \
    -c shared_buffers=512MB -c max_connections=300 -c synchronous_commit=on ${PG_CKPT[@]+"${PG_CKPT[@]}"}
  wait_for 60 "postgres" docker exec zeta-pg pg_isready -U postgres
  sleep 2
}

# The primary's checkpoints since it started (loading included), to show
# that its table pages were written during the run.
pg_checkpoints() {
  docker exec -u postgres zeta-pg psql -tA -F ' ' -c \
    "select 'postgres checkpoints:', num_timed, 'timed,', num_requested, 'by WAL volume,', buffers_written, 'buffers written' from pg_stat_checkpointer" \
    || true
}

run_postgres() {
  echo "== Postgres, 1 node"
  start_pg_primary
  run_bench postgres postgres-1node --url "$PG_URL"
  pg_variants postgres-1node
  pg_checkpoints
  stop zeta-pg
}

# Whether both standbys are in the commit quorum.
pg_quorum_of_two() {
  [ "$(docker exec -u postgres zeta-pg psql -tAc \
    "select count(*) from pg_stat_replication where sync_state = 'quorum'")" = 2 ]
}

run_pgsync() {
  echo "== Postgres, primary and two standbys, quorum commit"
  start_pg_primary
  docker exec zeta-pg bash -c "echo 'host replication all all scram-sha-256' >> /var/lib/postgresql/data/pg_hba.conf"
  docker exec -u postgres zeta-pg psql -q -c "select pg_reload_conf()" >/dev/null
  # Each standby copies the primary, then streams from it under its
  # cluster_name, which names it in synchronous_standby_names.
  for i in 2 3; do
    node "zeta-pg$i" -v "$(vol "zeta-pg$i-data")":/var/lib/postgresql/data \
      -u postgres -e PGPASSWORD=postgres --entrypoint bash postgres:17 -c "
        chmod 700 /var/lib/postgresql/data
        pg_basebackup -h zeta-pg -U postgres -D /var/lib/postgresql/data -R -X stream
        exec postgres -c cluster_name=s$i -c shared_buffers=512MB -c max_connections=300 ${PG_CKPT[*]}"
  done
  docker exec -u postgres zeta-pg psql -q -c "alter system set synchronous_standby_names = 'ANY 1 (s2, s3)'" \
    -c "select pg_reload_conf()" >/dev/null
  wait_for 90 "both standbys to join the commit quorum" pg_quorum_of_two
  run_bench postgres postgres-3node --url "$PG_URL"
  pg_variants postgres-3node
  pg_checkpoints
  stop zeta-pg zeta-pg2 zeta-pg3
}
