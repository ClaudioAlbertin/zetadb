#!/usr/bin/env python3
"""Writes the Grafana dashboard, grafana/dashboards/zeta.json.

Grafana's own format takes thousands of lines for what is said here in a few
hundred. Change this file, run it, and commit both; with --check it only says
whether the dashboard is up to date.

What keeps it easy to read:

- A chart is lines over time, of one size, four in a row of the grid. Only
  what a request spends its time on is stacked, as the sum says something.
- Titles are the terms an operator knows, short enough for a narrow window. The
  description says the rest in a sentence or two.
- The percentiles of a latency share a chart. Where it is split further, the
  one chosen at the top is shown.
- A node, range, operation or stage has the same color on every chart.
- Of the numbers at the top, those that say whether Zeta is well are green, or
  orange and red when it is not.
"""

import json
import pathlib
import sys

OUT = pathlib.Path(__file__).parent / "grafana/dashboards/zeta.json"
PROMETHEUS = {"type": "prometheus", "uid": "prometheus"}
TEMPO = {"type": "tempo", "uid": "tempo"}
LOKI = {"type": "loki", "uid": "loki"}

# Told apart also by people who confuse some colors, on a dark background.
PALETTE = [
    "#338ced",
    "#e76624",
    "#00a888",
    "#d28e05",
    "#e24d8b",
    "#0aac23",
    "#9887ef",
    "#eb6263",
]
GRAY = "#8a8f98"
# The background of a number: dark enough for white text.
GOOD, WARNING, CRITICAL = "#12705d", "#b4540f", "#b3261e"
BLUE, VIOLET = "#2360ad", "#6148b8"
UNKNOWN = "#3a3f47"
RATE = "suffix:/s"
PERCENTILES = (("p50", 0.5), ("p90", 0.9), ("p99", 0.99), ("p99.9", 0.999))
# An order, so shades of one color.
SHADES = {"p50": "#2a66a5", "p90": "#338ced", "p99": "#7db8f7", "p99.9": "#cfe4fd"}
CHOSEN = "${percentile:text}"  # In a title; "$percentile" is its value.


def colored(*names):
    """A color for each name; gray for those after the eighth."""
    return {n: PALETTE[i] if i < len(PALETTE) else GRAY for i, n in enumerate(names)}


OPERATIONS = colored("get", "put", "scan", "txn", "cross", "get_many", "write_many", "changes")
STAGES = colored(
    "commit", "queue", "read", "apply", "lock", "network", "pacing", "lease", "resolve", "install"
)
# Errors that say what the data is, or where to ask next: nothing went wrong
# (crates/zeta-server/src/export.rs).
EXPECTED = (
    "already_exists|not_found|condition_failed|unique_violation|conflict|"
    "not_leader|not_resolved"
)

panels = []
row_y = 0  # Where the current line of panels starts.
line_x = 0  # Where the next panel goes in it.
line_h = 0  # The height of the line.


def of(metric, labels=""):
    """The series of a metric on the chosen nodes."""
    extra = f",{labels}" if labels else ""
    return f'{metric}{{job="$job",instance=~"$node"{extra}}}'


def rate(metric, labels=""):
    return f"rate({of(metric, labels)}[$__rate_interval])"


def quantile(q, metric, by="", labels=""):
    le = f"le,{by}" if by else "le"
    return f"histogram_quantile({q}, sum by ({le}) ({rate(metric + '_bucket', labels)}))"


def place(kind, title, about, source, targets, w, h, **rest):
    global row_y, line_x, line_h
    if line_x + w > 24:
        row_y, line_x, line_h = row_y + line_h, 0, 0
    for i, target in enumerate(targets):
        target.update(refId=chr(ord("A") + i), datasource=source)
    panels.append(
        {
            "id": len(panels) + 1,
            "type": kind,
            "title": title,
            "description": about,
            "gridPos": {"x": line_x, "y": row_y, "w": w, "h": h},
            "datasource": source,
            "targets": targets,
            **rest,
        }
    )
    line_x, line_h = line_x + w, max(line_h, h)


def row(title):
    global row_y, line_x, line_h
    row_y, line_x, line_h = row_y + line_h, 0, 0
    place("row", title, "", None, [], 24, 1, collapsed=False, panels=[])


def number(title, expr, unit="short", steps=None, color=None):
    """A number before its recent course. `steps` are the values from which it
    is a warning and critical; if the first is the larger, from which on down.
    One that is neither good nor bad has a `color` instead. Without an answer
    from any node it is unknown: Grafana would show the last one it had."""
    if steps is None:
        colors = [(color, None)]
    elif None not in steps and steps[0] > steps[1]:
        colors = [(CRITICAL, None), (WARNING, steps[1]), (GOOD, steps[0])]
    else:
        colors = [(GOOD, None), (WARNING, steps[0]), (CRITICAL, steps[1])]
        colors = colors[:1] + [c for c in colors[1:] if c[1] is not None]
    place(
        "stat",
        title,
        "",
        PROMETHEUS,
        [{"expr": f"({expr}) or on () vector(-1)"}],
        6,
        4,
        fieldConfig={
            "defaults": {
                "unit": unit,
                "min": 0,
                "noValue": "–",
                "mappings": [
                    {"type": "value", "options": {"-1": {"text": "–", "color": UNKNOWN}}}
                ],
                "color": {"mode": "thresholds"},
                "thresholds": {
                    "mode": "absolute",
                    "steps": [{"color": c, "value": v} for c, v in colors],
                },
            },
            "overrides": [],
        },
        options={
            "colorMode": "background",
            "graphMode": "area",
            "justifyMode": "auto",
            "textMode": "value",
            "text": {"valueSize": 30},
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
        },
    )


def chart(title, about, queries, unit="short", colors=None, top=None, first=None, stack=False):
    """Lines over time. `queries` are (expression, legend) pairs. With `first`,
    each is a node or range, and that number gets the first color. `stack` is
    for parts whose sum says something."""

    def fixed(matcher, options, color):
        return {
            "matcher": {"id": matcher, "options": options},
            "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}],
        }

    if first is not None:
        # By the number in its name, whichever others are shown.
        overrides = [
            fixed("byRegexp", f"/(^|\\D){n}(:\\d+)?$/", PALETTE[(n - first) % len(PALETTE)])
            for n in range(len(PALETTE) + first)
        ]
    elif colors is None:
        names = [legend for _, legend in queries]
        overrides = [fixed("byName", n, c) for n, c in colored(*names).items() if "{" not in n]
    else:
        overrides = [fixed("byName", n, c) for n, c in colors.items()]
    defaults = {
        "unit": unit,
        "min": 0,
        "noValue": "none",
        "color": {"mode": "palette-classic"},
        "custom": {
            "drawStyle": "line",
            "lineWidth": 1,
            "fillOpacity": 10,
            "stacking": {"mode": "normal" if stack else "none", "group": "A"},
            "lineInterpolation": "linear",
            "showPoints": "never",
            # Joins what a missed answer of a node leaves open, no more.
            "spanNulls": 30000,
            "axisBorderShow": False,
            "axisColorMode": "text",
        },
    }
    if unit in ("short", RATE):
        # An idle one is a line at the bottom, not in a scale up to 100.
        defaults["custom"]["axisSoftMax"] = 1
    if top is not None:
        defaults["max"] = top
    place(
        "timeseries",
        title,
        about,
        PROMETHEUS,
        [{"expr": expr, "legendFormat": legend} for expr, legend in queries],
        6,
        6,
        fieldConfig={"defaults": defaults, "overrides": overrides},
        options={
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc", "hideZeros": True},
        },
    )


def traces(title, about, query):
    columns = (
        ("Service", "hidden", True),
        ("Trace ID", "width", 150),
        ("Start time", "width", 180),
        ("Duration", "width", 110),
    )
    place(
        "table",
        title,
        about,
        TEMPO,
        [
            {
                "queryType": "traceql",
                "query": query + " with (most_recent=true)",
                "limit": 50,
                "tableType": "traces",
            }
        ],
        12,
        7,
        fieldConfig={
            "defaults": {},
            "overrides": [
                {
                    "matcher": {"id": "byName", "options": name},
                    "properties": [{"id": f"custom.{key}", "value": value}],
                }
                for name, key, value in columns
            ],
        },
        options={"showHeader": True, "cellHeight": "sm"},
    )


# A line as a person reads it: the node, what it says, and the rest after it.
READABLE = (
    ' | json message="message" | line_format `{{.instance}}: {{.message}}'
    "{{range $k, $v := fromJson __line__}}"
    '{{if not (eq $k "timestamp" "level" "message" "target")}} {{$k}}={{$v}}{{end}}'
    "{{end}}`"
)


def logs(title, about, query):
    place(
        "logs",
        title,
        about,
        LOKI,
        [{"expr": query + READABLE, "queryType": "range"}],
        12,
        7,
        options={
            "showTime": True,
            "wrapLogMessage": True,
            "enableLogDetails": True,
            "sortOrder": "Descending",
            "dedupStrategy": "none",
        },
    )


def nodes(title, about, expr, unit="short", top=None):
    """A line for each node. Most clusters count them from 1."""
    chart(title, about, [(expr, "{{instance}}")], unit, top=top, first=1)


def ranges(title, about, expr, unit="short"):
    """A line for each range, on the node where the value is highest."""
    chart(title, about, [(f"max by (range) ({expr})", "range {{range}}")], unit, first=0)


REQUESTS = "zeta_request_duration_seconds"
STAGE = "zeta_request_stage_duration_seconds"
DISK = "zeta_disk_operation_duration_seconds"
UNEXPECTED = f'code!~"{EXPECTED}"'
DATA_DIR = 'dir="data"'
REFUSED_WHOLE = 'reason=~"connections|requests"'
# Those that carry data. The others are rare, and part of starting a client.
DATA = 'op!~"create_keyspace|create_index|register_session|topology|nodes"'

# Requests of clients. One sent on to another node, whole or in steps, counts
# there too, and one refused at the door as if it had taken no time.
SERVED = (
    f"clamp_min(sum({rate(REQUESTS + '_count')}) - sum({rate('zeta_forwarded_requests_total')})"
    f" - sum({rate('zeta_refused_total', REFUSED_WHOLE)}), 0)"
)

# Only "Nodes Down" takes a missing answer for a 0. If others did, all would look
# well with every node down.
number("Throughput", SERVED, RATE, color=BLUE)
number("Latency p99", quantile(0.99, REQUESTS), "s", color=VIOLET)
number(
    "Error Rate",
    f"sum({rate('zeta_request_errors_total', UNEXPECTED)})",
    RATE,
    steps=(0.01, 1),
)
number(
    "Load Shed",
    f"sum({rate('zeta_refused_total')})",
    RATE,
    steps=(0.01, 1),
)
number(
    "Nodes Down",
    f"count({of('up')}) - (sum({of('zeta_ready')}) or vector(0))",
    steps=(1, 2),
)
number(
    "Ranges Down",
    # Of all nodes, as any may know its leader.
    'sum(1 - max by (range) (zeta_range_has_leader{job="$job"}))',
    steps=(None, 1),
)
number(
    "Replicas Down",
    f"sum({of('zeta_range_voters')} - {of('zeta_range_live_voters')})",
    steps=(1, None),
)
number(
    "Disk Used",
    f"max(1 - {of('zeta_disk_free_bytes')} / {of('zeta_disk_size_bytes')})",
    "percentunit",
    steps=(0.8, 0.9),
)

row("Requests")
chart(
    "Throughput",
    "By operation, on every node that worked on them. `cross` is a step of a transaction, sent to "
    "the node that leads its range.",
    [(f"sum by (op) ({rate(REQUESTS + '_count', DATA)}) > 0", "{{op}}")],
    RATE,
    OPERATIONS,
)
chart(
    "Latency",
    "Of all requests, from reading one to its answer. Those refused at a limit count as 0.",
    [(quantile(q, REQUESTS, labels=DATA), name) for name, q in PERCENTILES],
    "s",
    SHADES,
)
chart(
    f"{CHOSEN} by Op",
    "Latency of each operation. The percentile is chosen at the top.",
    [(quantile("$percentile", REQUESTS, "op", DATA) + " > 0", "{{op}}")],
    "s",
    OPERATIONS,
)
chart(
    "Errors",
    "By code. `not_leader` is routine: the client tries the leader next.",
    [(f"sum by (code) ({rate('zeta_request_errors_total')}) > 0", "{{code}}")],
    RATE,
)
chart(
    "Time by Stage",
    "What a client's request spends its time on, on average. The largest part is where to look "
    "first. Steps that run side by side count each.",
    [
        (
            f"sum by (stage) ({rate(STAGE + '_sum')})"
            f" / on () group_left () {SERVED} > 0",
            "{{stage}}",
        )
    ],
    "s",
    STAGES,
    stack=True,
)
chart(
    f"{CHOSEN} by Stage",
    "Time a request spends in each stage it goes through.",
    [(quantile("$percentile", STAGE, "stage") + " > 0", "{{stage}}")],
    "s",
    STAGES,
)
nodes("Queue Depth", "Requests waiting for a replica thread.", of("zeta_queued_requests"))
chart(
    "Load Shedding",
    "Requests refused, by the limit that was reached. Clients retry.",
    [(f"sum by (reason) ({rate('zeta_refused_total')}) > 0", "{{reason}}")],
    RATE,
)

row("Resources")
nodes(
    "CPU",
    "Of all cores the node may use.",
    f"{rate('process_cpu_seconds_total')} / on (instance) {of('zeta_cpus')}",
    "percentunit",
    top=1,
)
nodes(
    "Replica Thread",
    "Utilization of the busiest one. It runs on one core: near 100% it is the limit.",
    f"max by (instance) ({rate('zeta_replica_thread_busy_seconds_total')})",
    "percentunit",
    top=1,
)
nodes("Memory", "Resident, caches included.", of("process_resident_memory_bytes"), "bytes")
nodes(
    "Disk Usage",
    "Of the disk with the data. A node that runs out of space stops.",
    f"1 - {of('zeta_disk_free_bytes', DATA_DIR)} / {of('zeta_disk_size_bytes', DATA_DIR)}",
    "percentunit",
    top=1,
)
nodes("Connections", "From clients.", of("zeta_client_connections"))
nodes(
    "Network Egress",
    "To clients and to other nodes.",
    f"sum by (instance) ({rate('zeta_network_sent_bytes_total')})",
    "Bps",
)
chart(
    "Saturation",
    "Use of limits, on the fullest node. At 100% requests are refused; without `fds`, files and "
    "connections cannot be opened.",
    [
        (f"max({of(used)} / {of(limit)})", name)
        for name, used, limit in (
            ("requests", "zeta_requests", "zeta_max_requests"),
            ("connections", "zeta_client_connections", "zeta_client_max_connections"),
            ("queue", "zeta_queued_requests", "zeta_max_requests"),
            ("queue memory", "zeta_waiting_bytes", "zeta_waiting_max_bytes"),
            ("feeds", "zeta_feed_reads", "zeta_feed_max_reads"),
            ("fds", "process_open_fds", "process_max_fds"),
        )
    ],
    "percentunit",
    top=1,
)
nodes(
    "Backpressure",
    "Times a connection reached its limit of requests in flight and was not read further.",
    f"sum by (instance) ({rate('zeta_connection_waits_total')})",
    RATE,
)

row("Replication")
nodes(
    "Leaders",
    "Ranges led. They carry most of the load, so they should be spread evenly.",
    f"sum by (instance) ({of('zeta_range_is_leader')})",
)
ranges(
    "Elections",
    "Expected after a restart; a problem if they keep coming.",
    f"changes({of('zeta_range_term')}[$__rate_interval])",
)
nodes(
    "Apply Lag",
    "Entries committed but not applied, in the worst range.",
    f"max by (instance) ({of('zeta_range_commit_index')} - {of('zeta_range_applied_index')})",
)
nodes(
    "Forwarded",
    "Sent on to the leader, at the cost of a round trip. Steps of transactions count.",
    f"sum by (instance) ({rate('zeta_forwarded_requests_total')})",
    RATE,
)

row("Storage")
nodes(
    f"WAL Fsync {CHOSEN}",
    "Every write waits for this on a majority of nodes, except with `--ack memory`.",
    quantile("$percentile", DISK, "instance", 'dir="log",op="sync"'),
    "s",
)
nodes(
    f"Disk Read {CHOSEN}",
    "Reads of data files on a cache miss.",
    quantile("$percentile", DISK, "instance", 'dir="data",op="read"'),
    "s",
)
nodes(
    "Cache Hit Ratio",
    "If it is low and reads are slow, a larger cache helps.",
    f"{rate('zeta_storage_cache_hits_total')} / ({rate('zeta_storage_cache_hits_total')}"
    f" + {rate('zeta_storage_cache_misses_total')})",
    "percentunit",
    top=1,
)
nodes(
    "Disk Writes",
    "WAL, flushes and compaction.",
    f"sum by (instance) ({rate('zeta_disk_written_bytes_total')})",
    "Bps",
)
nodes(
    "Data Size",
    "Sorted files and files of large values.",
    f"sum by (instance) ({of('zeta_storage_level_bytes')})"
    f" + on (instance) {of('zeta_storage_blob_bytes')}",
    "bytes",
)
nodes(
    "WAL Size",
    "Kept for replicas that are behind, and for a restart.",
    f"sum by (instance) ({of('zeta_range_log_bytes')})",
    "bytes",
)
nodes(
    "LSM Debt",
    "Compaction that is behind. From 1 on, writes are throttled.",
    of("zeta_storage_debt_pressure"),
)
nodes(
    "Write Stalls",
    "Writes blocked on a flush or compaction. Should be 0.",
    f"sum by (instance) ({rate('zeta_storage_write_stalls_total')})",
    RATE,
)

row("Transactions & CDC")
chart(
    "Txn Retries",
    "Across ranges: after a conflict, or to recover one whose outcome was unknown.",
    [
        (f"sum({rate('zeta_cross_retries_total')})", "conflict"),
        (f"sum({rate('zeta_cross_recoveries_total')})", "recovery"),
    ],
    RATE,
)
ranges(
    "Locks Held",
    "Keys locked by transactions across ranges. Near 0 between bursts.",
    of("zeta_range_cross_locks"),
)
ranges(
    "CDC Lag",
    "Of change feeds and follower reads behind the clock. Normally up to a second.",
    of("zeta_range_resolved_lag_seconds"),
    "s",
)
ranges(
    "TTL Expirations",
    "Records deleted on one replica. All delete the same.",
    rate("zeta_range_expired_records_total"),
    RATE,
)

SPAN = '{ resource.service.name = "zeta" && kind = server && '
row("Traces & Logs")
traces(
    "Slow Traces",
    "100 ms or more. Open one for its stages on each node.",
    SPAN + "duration >= 100ms }",
)
traces("Sampled Traces", "A few each second, to compare with.", SPAN + "traceDuration < 100ms }")
logs(
    "Warnings & Errors",
    "ERROR needs you. WARN: look into it if it lasts.",
    '{job="zeta", instance=~"$node", level=~"WARN|ERROR"}',
)
logs(
    "All Logs",
    "What the nodes did. A `slow request` line links to its trace: it needs `--log-level debug`.",
    '{job="zeta", instance=~"$node"}',
)


def variable(name, label, query, multi):
    v = {
        "type": "query",
        "name": name,
        "label": label,
        "datasource": PROMETHEUS,
        "query": {"query": query, "refId": name},
        "definition": query,
        "refresh": 2,
        "sort": 1,
        "includeAll": multi,
        "multi": multi,
    }
    if multi:
        v["allValue"] = ".*"
        v["current"] = {"text": "All", "value": "$__all"}
    return v


PERCENTILE = {
    "type": "custom",
    "name": "percentile",
    "label": "Percentile",
    "query": ", ".join(f"{name} : {q}" for name, q in PERCENTILES),
    "options": [
        {"text": name, "value": str(q), "selected": name == "p99"} for name, q in PERCENTILES
    ],
    "current": {"text": "p99", "value": "0.99"},
}
DASHBOARD = {
    "uid": "zeta",
    "title": "Zeta",
    "tags": ["zeta"],
    "schemaVersion": 41,
    "editable": True,
    # A crosshair on all panels at once.
    "graphTooltip": 1,
    "time": {"from": "now-15m", "to": "now"},
    "refresh": "10s",
    "templating": {
        "list": [
            variable("job", "Cluster", "label_values(zeta_build_info, job)", False),
            variable("node", "Node", 'label_values(zeta_build_info{job="$job"}, instance)', True),
            PERCENTILE,
        ]
    },
    "panels": panels,
}


def main():
    text = json.dumps(DASHBOARD, indent=1) + "\n"
    if "--check" in sys.argv:
        if not OUT.exists() or OUT.read_text() != text:
            sys.exit("the dashboard is out of date: run deploy/observability/dashboard.py")
        return
    OUT.write_text(text)


main()
