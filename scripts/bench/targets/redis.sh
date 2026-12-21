# Redis 7. No W7: it cannot refuse an overdraft and undo the rest.
#
# redis   one node, appendfsync always: each write is in the append-only
#         file, fsynced, before it is acknowledged.
# redis3  one Redis Cluster shard, a primary and two replicas, each
#         fsyncing every write. The load generator follows each write with
#         WAITAOF 1 1, which returns once it is fsynced on the primary and
#         on one replica: a majority, as Raft, though Redis's failover can
#         still lose acknowledged writes (it is not consensus). One
#         connection per client, so WAITAOF waits for that client's write
#         only; it costs one more round trip than a pipeline would.

REDIS_ARGS=(redis-server --appendonly yes --appendfsync always --save "")

run_redis() {
  echo "== Redis, 1 node"
  node zeta-redis -v "$(vol zeta-redis-data)":/data redis:7 "${REDIS_ARGS[@]}"
  sleep 2
  run_bench redis redis-1node --url redis://zeta-redis:6379
  stop zeta-redis
}

redis_replicas_online() {
  [ "$(docker exec zeta-redis redis-cli info replication | grep -c 'state=online')" = 2 ]
}

run_redis3() {
  echo "== Redis, primary and 2 replicas, WAITAOF 1 1"
  node zeta-redis -v "$(vol zeta-redis-data)":/data redis:7 "${REDIS_ARGS[@]}"
  for n in zeta-redis2 zeta-redis3; do
    node $n -v "$(vol $n-data)":/data redis:7 "${REDIS_ARGS[@]}" --replicaof zeta-redis 6379
  done
  wait_for 30 "the replicas to come online" redis_replicas_online
  run_bench redis redis-3node --url redis://zeta-redis:6379 --redis-waitaof 1,1 --connections "$CONCURRENCY"
  stop zeta-redis zeta-redis2 zeta-redis3
}
