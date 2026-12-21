#!/usr/bin/env bash
# Engine-level comparison: Zeta's LSM against RocksDB (leveled and
# universal), Bf-Tree and fjall, in process, natively on this machine.
#
#   scripts/bench-engines.sh <out.jsonl> [rounds] [engines] [configs] [dir]
#
# engines: comma-separated (default zeta,rocksdb,rocksdb-blob,rocksdb-universal,
#          bftree)
# configs: comma-separated keys:value_bytes (default 1000000:1024,4000000:128)
# dir:     where the data goes (default the RAM disk from scripts/ramdisk.sh,
#          so iterations cost the SSD nothing)
#
# Rounds are interleaved (every engine and config once per round), and each
# run's report lines become one JSON object per operation in <out.jsonl>.
# ENGINE_BIN overrides the binary, to compare builds.
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
out=${1:?usage: bench-engines.sh <out.jsonl> [rounds] [engines] [configs] [dir]}
rounds=${2:-3}
engines=${3:-zeta,rocksdb,rocksdb-blob,rocksdb-universal,bftree}
configs=${4:-1000000:1024,4000000:128}
dir=${5:-$("$here/scripts/ramdisk.sh")}
bin=${ENGINE_BIN:-$here/bench/engines/target/release/engine-compare}
label=${LABEL:-$(git -C "$here" rev-parse --short HEAD)}

for r in $(seq $((${ROUND0:-0} + 1)) $((${ROUND0:-0} + rounds))); do
  for cfg in ${configs//,/ }; do
    keys=${cfg%%:*}
    value=${cfg##*:}
    for e in ${engines//,/ }; do
      echo "round $r: $e, $keys keys of $value B" >&2
      log=$(ENGINE_VALUE=$value "$bin" "$e" "$keys" "$dir" 2>&1) || {
        echo "$log" | tail -5 >&2
        continue
      }
      echo "$log" | python3 -c '
import json, re, sys
label, rnd, keys, value = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
for line in sys.stdin:
    f = line.split()
    if len(f) < 3:
        continue
    engine, op = f[0], f[1]
    if op in ("get", "miss", "hot", "rw-get"):
        op = op + " " + f[2]
    if op == "in":
        op = "all"
    m = re.search(r"([\d.]+) ops/s.*p50\s+([\d.]+)us.*p99\s+([\d.]+)us.*p99\.9\s+([\d.]+)us.*max\s+([\d.]+)ms", line)
    w = re.search(r"wrote (\d+) MiB \(([\d.]+)x\)", line)
    s = re.search(r"settle\s+([\d.]+) s\s+on disk (\d+) MiB", line)
    rd = re.search(r"read ([\d.]+) KiB an op from the device", line)
    mem = re.search(r"memory\s+peak (\d+) MiB", line)
    row = {"label": label, "round": rnd, "engine": engine, "keys": keys, "value": value, "op": op}
    if m:
        row.update(ops=float(m[1]), p50_us=float(m[2]), p99_us=float(m[3]), p999_us=float(m[4]), max_ms=float(m[5]))
    elif w:
        row.update(op=op + "_bytes", wrote_mib=int(w[1]), amp=float(w[2]))
    elif rd:
        row.update(op=op + "_read", kib_per_op=float(rd[1]))
    elif s:
        row.update(op="settle", secs=float(s[1]), disk_mib=int(s[2]))
    elif mem:
        row.update(op="memory", peak_mib=int(mem[1]))
    else:
        continue
    print(json.dumps(row))
' "$label" "$r" "$keys" "$value" >>"$out"
      grep -E "stall" <<<"$log" | tail -3 >&2 || true
    done
  done
done
