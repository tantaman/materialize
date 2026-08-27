# Feed benchmark

Two questions with potentially different answers:

1. Can one cluster cheaply maintain a **shared** "recently modified issues"
   feed, and how much does the shape of the query matter?
2. What does it cost to maintain **many permission-specific versions** of that
   feed, one dataflow per subscriber?

The benchmark models an issue tracker: a Top-K over `issues` ordered by
`modified_at`, enriched with author and tag data, plus permission-scoped
variants of the same feed, and a fleet of `SUBSCRIBE`s over them.

## Usage

```
bin/mzcompose --find feed-benchmark run default
```

That runs both phases at the default scale (1M issues, 100k authors, 5 tags
per issue, 10k workspaces, 10k users, Top-100). A full run takes about an
hour. To iterate on the harness, shrink everything:

```
bin/mzcompose --find feed-benchmark run default \
    --issues 20000 --authors 1000 --tags 50 --workspaces 100 --users 200 \
    --load-seconds 10 --subscriber-counts 1,10
```

Every measurement is appended to `--record` (JSON) as it completes, so a run
that dies partway still leaves its results behind.

## Phases

`--phases view` measures each maintained view variant on its own: hydration
time, peak and steady memory, cold rehydration after a replica restart, and
behavior under sustained writes (delivery latency, output amplification,
materialization lag, CPU).

`--phases subscription` holds the shared views fixed and sweeps the
subscriber count for each subscription form. Each form starts with a
zero-subscriber run under the same write load; per-subscriber cost is charged
against that baseline, so the write load's own cost is not billed to the first
subscriber.

The two phases can run as separate invocations against the same instance:
the second run passes `--skip-load` and keeps the dataset and the writer
cluster's index.

## View variants (`--variants`)

| Variant | What it tells you |
|---|---|
| `topk_ids` | Raw cost of the maintained Top-K, no enrichment. |
| `topk_then_enrich` | Best plausible shared feed: rank first, then join author and tags for K rows. |
| `enrich_then_topk` | Deliberately bad control: enrich the whole population, then rank. |
| `topk_per_workspace` | Reusable permission scope: Top-K per workspace, combined per user later. |
| `acl_topk_per_user` | Arbitrary issue-level ACL joined before a per-user Top-K, all users in one view. |

`topk_then_enrich` and `enrich_then_topk` compute the same answer. The
difference is where the Top-K sits, which the harness verifies from
`EXPLAIN`: `plan_topk_inputs` records the operator feeding each `TopK`, and
`topk_reads_base_relation` is true only when every `TopK` reads a base
relation rather than a join or a union.

## Subscription forms (`--forms`)

| Form | What it tells you |
|---|---|
| `direct` | N identical subscriptions to one already-maintained collection. |
| `workspace_filter` | N filtered subscriptions sharing the maintained per-workspace feed. |
| `membership_topk` | N per-user Top-Ks over reusable workspace-scoped candidates. |
| `acl_topk` | N per-user subscriptions, each joining an arbitrary ACL before its own Top-K. |

The forms are ordered by how much each subscriber can share with its
neighbors. Note that a user's Top-K is not a filter of the global Top-K:
`TopK(issues visible to user)` and `filter-visible(TopK(all issues))` are
different queries, so every permission predicate has to run *below* the
Top-K. `membership_topk` exploits the fact that an issue ranked below K in
its own workspace cannot rank in a user's global Top-K, so K rows per
workspace are enough candidates. `acl_topk` is the case where no such
reduction exists.

`--subscriber-counts` sweeps the fan-out. The sweep for a form stops at the
first count where not every subscriber becomes ready, since larger counts
would only re-measure the same wall.

## What is measured, and how

**Hydration.** `CREATE MATERIALIZED VIEW` returning is not the end of the
work, so hydration is taken from `mz_internal.mz_hydration_statuses`, not from
the statement. `--measure-restart` (on by default) then sets the cluster's
replication factor to 0 and back to 1 and re-measures, which is the cost paid
on every replica restart and cluster resize.

**Memory and CPU.** environmentd and every clusterd share one container, so a
container-level number cannot separate the adapter from the dataflow layer.
One long-lived `docker exec` samples `/proc` twice a second and attributes
each clusterd to the cluster id it was started with, from its
`--opentelemetry-resource=cluster_id=` argument.
`mz_internal.mz_cluster_replica_metrics` reports the same thing but only as
often as the orchestrator scrapes it, which is too coarse for a hydration
peak.

**Delivery latency** is measured at the subscriber, from the row's
`mz_timestamp` (when the write became visible) to local arrival. It has a
floor set by `default_timestamp_interval`, which is 1s in production and
therefore here: a write is timestamped at a tick and released when the
frontier passes it, so a p50 near half the interval is the setting, not the
dataflow. `--timestamp-interval` changes it for a run.

**Output amplification** (`output_rows_per_input_row`) counts the rows a
subscriber receives per row written. A feed ordered by `modified_at` where
every write goes to the top costs one insertion and one retraction per write,
so 2.0 is the floor for a single shared feed; a per-user view multiplies that
by the number of users each issue is visible to.

**Materialization lag** is polled from
`mz_internal.mz_materialization_lag` on `mz_catalog_server`, so the polling
does not add work to the cluster being measured. `lag_slope_ms_per_s`
distinguishes a lag that is merely high from one that is still growing.

## Write load

`WriteLoad` rewrites `issues.modified_at` to `now()` at a target row rate, so
every write enters the feed. Rows are addressed by a literal `IN` list, which
is the only form the writer cluster's index serves as lookups. At a million
issues the alternatives are not close:

| `UPDATE ... WHERE ...` | 100 rows |
|---|---|
| `id IN (<100 literals>)` | ~110 ms |
| `id >= a AND id < a + 100` | 1.3-8.7 s |
| `id = ANY($1)` | ~12 s |

The range and parameterized-array forms scan the whole arrangement. At small
scale that scan is cheap enough to hide the difference, which makes this an
easy thing to get wrong when sizing a load generator against a small dataset.
The achieved rate is reported alongside the target, because the write path,
not the dataflow, is often the limit.

The write path runs on its own cluster (`feed_writer`) holding an index on
`issues (id)`. Reads for the `UPDATE` are served there, which keeps that
arrangement out of the memory attributed to the cluster under test
(`feed_bench`).

## Caveats

- Local Docker is not a performance environment. Every process shares one
  container and one machine's cores, so absolute numbers are only comparable
  within a run. Use the harness to compare *shapes*, and rerun the same
  configuration on real hardware for absolute numbers.
- Subscribers are Python threads, one connection each. Past a few thousand,
  the harness is a plausible bottleneck; treat a fan-out ceiling as an upper
  bound on the harness, not proof of a limit in Materialize, until the same
  point is reproduced with a lighter client. `fleet.harness_limited` in the
  results marks the case where the harness, not Materialize, gave out. The
  fleet uses 512 KiB thread stacks for the same reason: at the default 8 MiB,
  a thousand subscribers ask for 8 GiB of address space, and a machine with
  tight commit accounting refuses the mapping.
- Each subscriber decodes every row it receives in Python. The delivered row
  rate is `subscribers x writes/s x rows per write`, so a high write rate at
  high fan-out measures the client, and a fleet that is behind keeps a growing
  backlog in flight. A thousand subscribers taking 40k rows/s for a minute has
  been enough to kill the harness process outright. Keep
  `--subscriber-write-rate` and `--load-seconds` low when sweeping
  `--subscriber-counts` into the thousands, and read
  `rows_per_subscriber_per_write` in the results: for `direct` it is 2.0 when
  the fleet kept up and lower when it did not, which marks the rows whose
  latencies describe the client rather than Materialize.
