# SQLite, in process, inside the load generator's container (CLIENT_CPUS, default 4), on
# a volume of its own. WAL mode with synchronous=FULL: a commit returns
# once fsynced. No W7.

run_sqlite() {
  echo "== SQLite, in process"
  run_bench sqlite sqlite --url /sqlite/bench.sqlite
}
