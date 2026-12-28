#!/usr/bin/env bash
# The extended tier's fuzzing (SPEC §10.1, R-VER-2): the randomized model,
# crash, storage and simulation tests, round after round, each round on
# seeds no other run has used (ZETA_SEED_BASE), until HOURS have passed.
# Run only when the owner asks. The accelerated soak (R-PERF-3), the
# tier's other half, has no script yet.
#
# Settings: HOURS (default 4), ZETA_TEST_SCALE (default 20).
# Each round's base and result go to target/extended/<time>.log; a
# failing round keeps its whole output beside it. To reproduce one:
#   ZETA_SEED_BASE=<base> ZETA_TEST_SCALE=<scale> cargo test --release ...
# or ZETA_SEED=<seed> for the seed a failure names. A seed that finds a
# bug joins the fixed sets (R-VER-2).
set -uo pipefail
cd "$(dirname "$0")/.."
# Temporary files in memory, sparing the disk (scripts/ramdisk.sh).
ram=$(scripts/ramdisk.sh)
[[ -n "$ram" ]] && export TMPDIR="$ram/"
HOURS=${HOURS:-4}
export ZETA_TEST_SCALE=${ZETA_TEST_SCALE:-20}
dir=target/extended
mkdir -p "$dir"
log="$dir/$(date +%Y%m%d-%H%M%S).log"

core=(cargo test --release --no-fail-fast -p zeta-core --test model_based --test crash --test lsm --test ordered
  --test changes --test groups --test snapshot --test read_at)
replica=(cargo test --release --no-fail-fast -p zeta-replica --test sim --test groups_sim
  --test intake_sim --test order_sim --test order_raft_sim)
tests() {
  local rc=0
  "${core[@]}" "$@" || rc=$?
  "${replica[@]}" "$@" || rc=$?
  return $rc
}
tests --no-run -q || exit 1

end=$((SECONDS + HOURS * 3600))
round=0 failed=0
while ((SECONDS < end)); do
  round=$((round + 1))
  # Far above the fixed sets (0 to a few tens of thousands), and apart
  # from other rounds and runs.
  base=$(((((RANDOM << 15) | RANDOM) + 1) * 1000000))
  out="$dir/round-$base.out"
  t0=$SECONDS
  if ZETA_SEED_BASE=$base tests >"$out" 2>&1; then
    echo "round $round base $base scale $ZETA_TEST_SCALE: ok in $((SECONDS - t0)) s" | tee -a "$log"
    rm -f "$out"
  else
    failed=$((failed + 1))
    echo "round $round base $base scale $ZETA_TEST_SCALE: FAILED in $((SECONDS - t0)) s, output in $out" | tee -a "$log"
  fi
done
echo "$round rounds, $failed failed" | tee -a "$log"
((failed == 0))
