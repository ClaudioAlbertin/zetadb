# TigerBeetle (TB_VERSION, default 0.18.1), on request: a 3-replica
# cluster (CPUS each, default 2) running its own `benchmark` command: accounts,
# then TB_TRANSFERS transfers (default 2,000,000) in batches of 8,189,
# each transfer one record and two balance updates, committed once a
# replication quorum has it durable. It is a ledger, not a key-value
# store, so it cannot run W1-W5, and its numbers (transfers/s, latency per
# batch) are not comparable with W7's until both run a common ledger
# workload (ROADMAP). It gets 3 GiB per replica: it allocates about 2.3
# GiB up front even with the smallest grid cache, and 2 GiB is killed for
# lack of memory.

TB_IMG=ghcr.io/tigerbeetle/tigerbeetle:${TB_VERSION:-0.18.1}
TB_TRANSFERS=${TB_TRANSFERS:-2000000}

run_tigerbeetle() {
  echo "== TigerBeetle ${TB_VERSION:-0.18.1}, 3 replicas"
  local addr log
  # io_uring needs seccomp off; IPC_LOCK lets it lock its memory. Started
  # idle first, since every replica needs every replica's address.
  for i in 1 2 3; do
    docker run -d --name zeta-tb$i --label "$TAG" --network $NET --cpus $CPUS --memory 3g \
      --security-opt seccomp=unconfined --cap-add IPC_LOCK -v "$(vol zeta-tb$i-data)":/data \
      --entrypoint sleep $TB_IMG infinity >/dev/null
  done
  addr=$(for i in 1 2 3; do echo -n "$(ip_of zeta-tb$i):3000,"; done)
  addr=${addr%,}
  for i in 0 1 2; do
    docker exec zeta-tb$((i + 1)) /tigerbeetle format --cluster=0 --replica=$i --replica-count=3 \
      /data/0_$i.tigerbeetle >/dev/null 2>&1
    docker exec -d zeta-tb$((i + 1)) sh -c "/tigerbeetle start --cache-grid=256MiB --addresses=$addr \
      /data/0_$i.tigerbeetle > /data/log 2>&1"
  done
  sleep 5
  # Uniform accounts, then hot ones (Zipf), where per-key contention shows.
  # Accounts persist across runs, so the second creates its own.
  for dist in uniform zipfian; do
    log=$(docker run --rm --label "$TAG" --network $NET --cpus "$CLIENT_CPUS" --security-opt seccomp=unconfined \
      --cap-add IPC_LOCK $TB_IMG benchmark --addresses="$addr" --account-count="$RECORDS" \
      --account-distribution=$dist --transfer-count="$TB_TRANSFERS" 2>&1)
    echo "$log" | grep -E "load accepted|batch latency"
    for i in 1 2 3; do
      if docker exec zeta-tb$i grep -q "oom_kill [1-9]" /sys/fs/cgroup/memory.events; then
        echo "TigerBeetle replica $i ran out of memory" >&2
        exit 1
      fi
    done
    echo "$log" | awk -v label=tigerbeetle-3node -v dist=$dist -v records="$RECORDS" '
      /load accepted/ { ops = $4 }
      /batch latency p50 / { p50 = $5 }
      /batch latency p99 / { p99 = $5 }
      /batch latency p100 / { max = $5 }
      /transfer batch size/ { batch = $5 }
      END {
        if (ops == "") exit 1
        printf "{\"label\":\"%s\",\"target\":\"tigerbeetle\",\"workload\":\"tb-transfers-%s\",\"mode\":\"closed\",", label, dist
        printf "\"records\":%s,\"batch\":%s,\"ops_per_s\":%s,", records, batch, ops
        printf "\"p50_ms\":%s,\"p99_ms\":%s,\"max_ms\":%s,\"latency_of\":\"batch\"}\n", p50, p99, max
      }' | record
  done
  stop zeta-tb1 zeta-tb2 zeta-tb3
}
