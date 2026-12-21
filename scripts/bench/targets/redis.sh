# Redis 7. No W7: it cannot refuse an overdraft and undo the rest.
#
# redis   one node, appendfsync always: each write is in the append-only
#         file, fsynced, before it is acknowledged. Redis's replication is
#         asynchronous and its failover is not consensus, so a replicated
#         setup would not give RPO 0 either way; only the one node is
#         measured (E-0182).

REDIS_ARGS=(redis-server --appendonly yes --appendfsync always --save "")

run_redis() {
  echo "== Redis, 1 node"
  node zeta-redis -v "$(vol zeta-redis-data)":/data redis:7 "${REDIS_ARGS[@]}"
  sleep 2
  run_bench redis redis-1node --url redis://zeta-redis:6379
  stop zeta-redis
}

