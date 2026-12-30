# Proposal: filters on scans

Date: 2026-12-24. Status: **built** as proposed (R-API-12, E-0344), with one change:
a value kept in a file of its own is not read for a record that is left out. The owner asked for
additional conditions on what a scan returns. They only cut down what the
named index returns: no query planner, no statistics. Cheaper ways to skip
records are welcome.

Statements about Zeta were read in the code or the spec, and other systems
have a source. The rest, the design included, is **[analysis]**.

## 1. What it looks like

A scan already says which records it wants with a span: `KeyPrefix`,
`KeyRange`, `IndexPrefix` or `IndexRange`. A filter is one more span that the
record must also be in:

```go
// Customer 7's orders, newest first, but only the open ones.
orders := client.Scan(ctx, "orders", zeta.IndexPrefix("customer", 7),
    zeta.Where(zeta.IndexPrefix("status", "open")),
    zeta.Reverse(),
)
```

```rust
let orders = db
    .scan("orders")
    .index_prefix("customer", key![7])
    .filter(index_prefix("status", key!["open"]))
    .reverse();
```

- `Where(a, b)` asks for both. `WhereNot(a)` asks for records outside a span;
  `WhereAny(a, b)` for those in at least one.
- **The rule:** a record passes a span if scanning that span would return it. A
  record may have several keys in one index, such as one per tag, and one of
  them in the span is enough. So `Where(IndexPrefix("tag", "red"),
  IndexPrefix("tag", "sale"))` finds what has both tags.
- The scan's index alone decides the order and what is visited. Swapping the
  index and the filter gives the same records, in another order and at another
  cost. The application chooses, as it does for every read (R-DATA-6).
- `Limit(n)` counts the records returned, not those visited.

It needs no new way to describe a condition, and whoever can scan can filter.

**What it cannot do.** Values are opaque to the server (R-DATA-3), so what is to
be filtered on must be in a key. A value-only field can be made filterable by
adding a key to its records.

## 2. What it costs

| The filter is on | Decided from | Saves |
|---|---|---|
| the primary key | the index entry | reading the record |
| another index | the record's keys | sending the record |

The second kind still reads each record, but not its value if that is stored
apart (512 bytes or more). A filter that drops most of what it visits is
therefore a sign that an index is missing: one on (customer, status) visits only
the matches. The guides should say so, and a metric should show it: records
visited beside records returned.

**Bounded work.** A page ends once it has visited 1,000 records that do not
match, as it does for expired ones today (R-API-9), or read 4 MiB, the ones
dropped included. It may then be short or empty and still have a cursor. Loops
over a scan ask for the next page by themselves and never show this.

## 3. Skipping within an index

Say an index has the key (customer, day), and a scan wants one day for all
customers. No prefix or range says that. A placeholder would:

```go
zeta.Where(zeta.IndexPrefix("customer_day", zeta.Any, "2026-12-24"))
```

If the scan runs through that same index, the server need not visit every entry:
from customer 7 it can jump to (7, 2026-12-24), and from there to the next
customer. SQLite calls this a skip-scan and uses it only once statistics show
that the first column repeats often [1]. Zeta has none, but can
decide as it goes: step to the next entry, and jump only after a few misses in a
row.

That is a second step, worth taking once someone needs it. The first works
without it, and `Any` can be added later without changing anything.

## 4. How others do it

- **DynamoDB** filters after reading: a filtered query costs the same as an
  unfiltered one, and the limit counts items before the filter, so a page can
  come back with fewer than asked for, or none [2] [3]. Zeta's limit would count
  matches, which is what a caller means by it.
- **Bigtable** filters on row keys, columns, values and timestamps, and warns
  that a filter without a key range reads the whole table [4].

## 5. Scope

- **First:** scans, in both clients, the reference model, the simulators and the
  comparison with it, with the metric above.
- **Not now:** `Any` and skipping; range deletes, where a filter would decide
  what is destroyed; change feeds, where a record that stops matching would have
  to be reported as gone.

## 6. For the owner

Is a filter a further span, as in §1, the right shape?

Recommended: yes, with `Where`, `WhereNot` and `WhereAny`, and without `Any` at
first.

## Sources

1. SQLite, "The SQLite Query Optimizer Overview", §6,
   https://www.sqlite.org/optoverview.html
2. AWS, "Filter expressions for the Query operation in DynamoDB",
   https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Query.FilterExpression.html
3. AWS, "Scanning tables in DynamoDB",
   https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Scan.html
4. Google Cloud, "Bigtable: use filters",
   https://docs.cloud.google.com/bigtable/docs/using-filters
