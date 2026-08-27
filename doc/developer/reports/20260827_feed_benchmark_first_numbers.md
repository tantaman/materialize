# Feed benchmark: shared feeds, personalized feeds, first numbers

- **Date:** 2026-08-27
- **Scope:** `test/feed-benchmark`, both phases (`view`, `subscription`).
- **Data source:** a single-container mzcompose run on a 4-core / 15.7 GiB
  Linux VM, `v26.40.0-dev.0 (ad062d00d)`. Cluster under test
  `scale=1,workers=4,mem=8GiB`; write path on a separate
  `scale=1,workers=2,mem=4GiB` cluster.

Someone evaluating Materialize for an issue-tracker feed asked two questions
that sound like one question:

1. Can one cluster cheaply maintain a **shared** "recently modified issues"
   feed, enriched with author and tag data?
2. Can it maintain **thousands of permission-specific versions** of that feed,
   one per user?

These have different answers, and the second one is not a filter of the first.
`TopK(issues visible to user)` is not `filter-visible(TopK(all issues))`: if
the global top 100 contains 90 issues Alice cannot see, filtering it hands her
10 rows, not her top 100. Every permission predicate has to run *below* the
Top-K, which is what makes personalization expensive.

## Caveats up front

This is a single-container run on a four-core VM. environmentd, every
clusterd, and the load generator share those four cores, so absolute
throughput here is not a product number. What the run is good for is
*ratios between shapes measured on the same box*, and for finding which
shapes fall over first. Two specific distortions to keep in mind:

- The write generator competes with the dataflow layer for the same cores.
  Targets above a few hundred rows/s are not reached (see below), and the
  point where a variant stops keeping up is a property of this box.
- Subscribers are Python threads. At 1000 subscribers the harness itself is a
  plausible latency bottleneck, so high delivery latency at high fan-out is an
  upper bound on Materialize's contribution, not a measurement of it.

Delivery latency also has a floor that has nothing to do with the dataflow:
`default_timestamp_interval` is 1 s, so a table write is timestamped at a tick
and released to subscribers when the frontier passes it. A p50 near 500 ms is
that setting.

## Dataset

1,000,000 issues, 100,000 authors, 500 tags at 5 tags per issue (5M
`issue_tags` rows), 10,000 users, and an arbitrary issue-level ACL of 5 users
per issue (5M `issue_acl` rows). The view phase used 10,000 workspaces; the
subscription phase reloaded the dataset with 1,000 (see "The per-workspace
variant is scale-sensitive" below). Top-K is 100 throughout. The view phase
measured 60 s write windows at 100 and 1000 rows/s; the subscription phase
measured 20 s windows at 10 rows/s, because a fleet of a thousand Python
subscribers cannot drain more than that.

The write load rewrites `issues.modified_at` to `now()`, so every write enters
the feed: the worst case for a `modified_at DESC` Top-K and the honest case
for a "recently touched" feed.

## Results — one shared feed

| variant | Top-K input | hydration s | cold rehydrate s | peak MiB | idle MiB | arrangement MiB | output rows |
|---|---|---|---|---|---|---|---|
| `topk_ids` | `ReadStorage` | 5.9 | 4.9 | 582 | 396 | 56 | 100 |
| `topk_then_enrich` | `ReadStorage` | 11.6 | 12.0 | 1838 | 885 | 198 | 100 |
| `enrich_then_topk` | `Union` | 20.4 | 21.8 | 1566 | 1238 | 552 | 100 |
| `topk_per_workspace` | `Join` | 7.7 | 6.7 | 1129 | 731 | 138 | 1,000,000 |
| `acl_topk_per_user` | `Join` | 32.6 | 30.4 | 2165 | 1246 | 496 | 1,000,000 |

`topk_then_enrich` and `enrich_then_topk` return the same 100 rows. The
optimizer does **not** move the Top-K for you: in `enrich_then_topk` the
`TopK` sits above a `Union` of the join results, exactly as written. Ranking
first is a decision the query author makes.

| variant | target rows/s | achieved rows/s | p50 ms | p99 ms | out rows/write | lag max ms | lag slope ms/s | cluster CPU |
|---|---|---|---|---|---|---|---|---|
| `topk_ids` | 100 | 96.9 | 522 | 1109 | 2.00 | 2 | 0.00 | 0.78 |
| `topk_ids` | 1000 | 750.8 | 19729 | 28489 | 2.00 | 18008 | 428.94 | 1.33 |
| `topk_then_enrich` | 100 | 95.1 | 1312 | 2385 | 2.00 | 16 | 0.07 | 1.08 |
| `topk_then_enrich` | 1000 | 733.2 | 44725 | 57374 | — | 37992 | 859.34 | 1.39 |
| `enrich_then_topk` | 100 | 94.4 | 740 | 1500 | 2.00 | 9 | 0.02 | 0.92 |
| `enrich_then_topk` | 1000 | 730.7 | 32217 | 45779 | — | 25897 | 631.19 | 1.37 |
| `topk_per_workspace` | 100 | 96.1 | 514 | 1019 | 2.00 | 2 | -0.01 | 0.52 |
| `topk_per_workspace` | 1000 | 888.2 | 557 | 1035 | 2.00 | 1 | -0.01 | 0.63 |
| `acl_topk_per_user` | 100 | 95.2 | 574 | 1168 | 10.00 | 983 | 5.75 | 0.72 |
| `acl_topk_per_user` | 1000 | 705.5 | 15821 | 25362 | 10.00 | 17994 | 435.94 | 1.34 |

Amplification at 1000 rows/s is left out where the system never caught up
inside the window: the observer's counts then describe the backlog, not the
steady state.

### Rank first, but for the reasons that show up here

Ranking before enrichment is the better shape, and the run says so, but not
where the argument usually points. Steady-state cost at 100 writes/s is *not*
where it wins: `topk_then_enrich` ran at 1.08 cores with a 1.3 s p50 delivery
latency, against 0.92 cores and 740 ms for `enrich_then_topk`.

That inversion has a plausible mechanism, and it is worth understanding before
taking the rank-first advice as unconditional. In the enrich-first plan, every
issue's tag aggregate and author join are already maintained, so a write that
enters the feed swaps in a row that is already assembled. In the rank-first
plan the enrichment happens *after* the ranking: each row entering the top 100
triggers a fresh lookup into the 5M-row `issue_tags` arrangement and a
`string_agg` over that key, on the critical path between the write and the
subscriber. Rank-first moves work off the population and onto the feed's
churn.

Where rank-first wins is everything that scales with the population:

- Hydration: 11.6 s against 20.4 s, and cold rehydration 12.0 s against 21.8 s.
  That cost is paid on creation, on every replica restart, and on every
  cluster resize.
- Arrangement footprint: 198 MiB against 552 MiB, and idle process memory
  885 MiB against 1238 MiB.

Both collapse at 1000 writes/s on this box, with `topk_then_enrich` the worse
of the two once behind (38 s of lag against 26 s). Neither design survives a
rate this machine's write path can barely produce.

One thing rank-first does **not** avoid: the enrichment relations are still
arranged in full. Its plan contains

```
ArrangeBy keys=[[#0{issue_id}], [#1{tag_id}]]
  ReadStorage materialize.feed.issue_tags
```

so all 5M `issue_tags` rows are arranged twice for the delta join, even though
only 100 issues are ever looked up. That is most of the difference between the
56 MiB of `topk_ids` and the 198 MiB here. Ranking first saves the *reduce
over the whole population*; it does not save the memory of the relations you
join to.

### The Top-K over a million rows is the expensive part

`topk_ids` maintains one hundred rows of output from a million rows of input
and still holds 396 MiB idle with a 56 MiB arrangement. Materialize's indexes
do not accelerate `ORDER BY`/`LIMIT`; a non-monotonic Top-K is maintained as a
hierarchy of reductions over the whole input, and that hierarchy is the
memory. `LIMIT INPUT GROUP SIZE` (set here to the true group size) tunes the
number of levels, not the existence of them.

### Permission scopes are cheap; per-user ACLs are not

`acl_topk_per_user` maintains all 10,000 users' personalized top-100 feeds in
one view. It is the most expensive variant on every axis: 32.6 s to hydrate,
30.4 s to rebuild, 496 MiB of arrangements, 1246 MiB idle. And its
amplification is exactly 10.0 output rows per input row — 5 users per issue
times one insertion and one retraction each. That number is the ACL fan-out,
and it is a multiplier on everything downstream.

At 100 writes/s it was also the only shared-feed variant with visible lag
(983 ms max, and a positive slope of 5.8 ms/s), where the non-personalized
feeds sat at 2-16 ms.

### The per-workspace variant is scale-sensitive

With 10,000 workspaces and 1M issues, each workspace holds ~100 issues, which
is exactly K: "top 100 per workspace" is every issue, and the variant
degenerates into an arrangement pass-through. That is why it posts the best
numbers in the table (888 rows/s sustained with 1 ms of lag) — it is barely
doing a Top-K. The subscription phase therefore reran the dataset with 1,000
workspaces, where each workspace holds ~1,000 issues and the per-workspace
Top-K discriminates 10:1 (hydration 9.9 s, 176 MiB of arrangements, 100,000
output rows).

Anyone reading the candidate-reduction argument — maintain K per scope, union
the user's scopes, rank the at-most `K × scopes` candidates — should check
that ratio before believing a per-scope Top-K is buying anything.

## Results — many subscribers

The subscription sweep ran on a second dataset, identical except for 1,000
workspaces instead of 10,000, so the per-workspace Top-K discriminates. Each
form starts with a zero-subscriber run under the same write load, and the
sweep stops at the first count where not every subscriber comes up. Write load
10 rows/s, 20 s windows.

| form | N | dataflows | startup s | peak MiB | idle MiB | KiB/subscriber | cluster CPU | envd CPU | shared view lag max ms |
|---|---|---|---|---|---|---|---|---|---|
| `direct` | 1 | 8 | 0.1 | 1014 | 926 | — | 0.57 | 0.19 | 3 |
| `direct` | 10 | 17 | 0.2 | 1042 | 917 | — | 0.67 | 0.18 | 0 |
| `direct` | 100 | 107 | 0.4 | 1138 | 937 | 2,058 | 0.79 | 0.19 | 0 |
| `direct` | 1000 | 1008 | 6.0 | 2179 | 1044 | 1,162 | 0.73 | 0.17 | 3505 |
| `workspace_filter` | 1 | 8 | 0.1 | 1086 | 1010 | — | 0.59 | 0.22 | 54 |
| `workspace_filter` | 10 | 17 | 0.1 | 1084 | 1000 | — | 0.63 | 0.19 | 0 |
| `workspace_filter` | 100 | 107 | 0.7 | 1168 | 1008 | 1,638 | 0.84 | 0.25 | 143 |
| `workspace_filter` | 1000 | 1008 | 8.9 | 2085 | 1106 | 1,002 | 0.83 | 0.22 | 8510 |
| `membership_topk` | 1 | 8 | 0.1 | 1130 | 1052 | — | 0.66 | 0.22 | 65 |
| `membership_topk` | 10 | 17 | 0.2 | 1194 | 1041 | — | 0.66 | 0.18 | 0 |
| `membership_topk` | 100 | 107 | 1.0 | 2124 | 1114 | 10,342 | 0.94 | 0.18 | 954 |
| `membership_topk` | 1000 | 1008 | 9.4 | 4755 | 2091 | 2,728 | 0.89 | 0.16 | 9360 |
| `acl_topk` | 1 | 8 | 0.1 | 1514 | 1246 | 274,432 | 0.67 | 0.19 | n/a |
| `acl_topk` | 10 | 17 | 0.2 | 3102 | 1305 | 183,987 | 0.98 | 0.16 | n/a |
| `acl_topk` | 100 | — | — | — | — | — | — | — | — |

`KiB/subscriber` is `(peak - idle) / N` for that row. At N of 1 and 10 the
difference is inside the noise of a process's RSS, so it is left out except
where the per-subscriber cost is large enough to clear it. `acl_topk` has no
maintained view of its own, so it has no materialization lag to report.

### Every subscription really is a dataflow

`dataflows` is the count of dataflows on the cluster, sampled after the load
window: 8, 17, 107, 1008 against a background of 7. One dataflow per
subscription, every time, including the `direct` case where all thousand
subscriptions read the same maintained collection and could in principle share
everything. That matches what the optimizer does: each `SUBSCRIBE` gets its own
dataflow description and its own sink, importing the existing arrangement
rather than sharing an existing dataflow.

Installing them is cheap: a thousand subscriptions came up in 6 to 9.4 seconds
across all four forms, and startup per subscriber stayed flat (p99 0.71 s at
N=1000 for `direct`).

### The cost per subscriber is the whole story

- Sharing a maintained collection: **~1.2 MiB per subscriber** on the cluster
  and ~0.36 MiB in environmentd (`direct`).
- Filtering a maintained collection: **~1.0 MiB per subscriber**
  (`workspace_filter`). A `WHERE workspace_id = k` on top of a shared feed is
  no more expensive than reading the feed.
- A per-user Top-K over reusable workspace-scoped candidates:
  **~2.7 MiB per subscriber** (`membership_topk`). A thousand personalized
  feeds fit in 4.8 GiB on one four-worker cluster.
- An arbitrary issue-level ACL joined before the Top-K: **~180-270 MiB per
  subscriber** (`acl_topk`). Ten subscribers took the replica to 3.1 GiB. At
  a hundred, the cluster exhausted the machine's 15.7 GiB and the measurement
  never completed; the run was killed after fifteen minutes of thrashing.

That is a factor of roughly 150 between the reusable-scope design and the
arbitrary-ACL design, and it is not a tuning difference. Each `acl_topk`
subscriber's dataflow joins `issues` to `issue_acl` for its own user, so each
one arranges its own slice of a 1M-row and a 5M-row relation. Nothing is
shared, because nothing *can* be shared: the ACL predicate has to run below
the Top-K, so the Top-K is per user, and so is everything under it.

The candidate-reduction argument is what rescues the middle case. Because an
issue ranked below 100 in its own workspace cannot rank in a user's global top
100, a user in five workspaces needs at most 500 candidates, and those
candidates come from a view every user shares. The measurement says that
reduction is worth about two orders of magnitude per subscriber.

### Freshness degrades before memory does

At a thousand subscribers the shared view's own materialization lag went to
3.5 s (`direct`), 8.5 s (`workspace_filter`), and 9.4 s (`membership_topk`),
from single-digit milliseconds at zero. Subscriber sinks run on the same
cluster as the view they read, and a thousand of them are enough to stop that
cluster keeping its view fresh, at 0.73-0.89 cores of a four-worker replica
and well before memory becomes the limit. Anyone planning to attach thousands
of subscriptions should put them on a cluster that is not the one maintaining
the feed, and should measure the feed's lag, not just the subscribers'.

### What this run cannot tell you

Delivery latency at high fan-out is a measurement of the harness. At N=1000
`direct`, subscribers received 1.81 rows per write instead of 2.0, meaning the
fleet was still draining when the window closed, while the server sat at 0.73
cluster cores and 0.17 environmentd cores. The p50 of 24 s in that row is
Python's, not Materialize's. The lower fan-out rows (p50 0.8-3.1 s, against a
1 s timestamp-interval floor) are the trustworthy ones.

The filtered and personalized forms deliver very few rows per subscriber
(`rows/sub/write` of 0.002-0.012), because a write to a random issue reaches
only the one workspace or the five ACL'd users it belongs to. Their latency
percentiles are undersampled and, at N=1000, empty. Targeting the write load
at the scopes the fleet subscribes to would fix this and is the obvious next
change to the harness.

## Answering the two questions

**Can one cluster cheaply maintain the shared feed?** Yes, at this scale. A
million issues, enriched with author and tags, ranked to a top 100, hydrates
in 11.6 s and idles at 885 MiB with the Top-K written first. It absorbs 100
writes/s with 16 ms of lag and hands each change to a subscriber in about a
second, of which half is the timestamp interval. It does not absorb 1000
writes/s on four cores, and this box could not produce much more than 750
writes/s anyway, so where the real ceiling sits is a question for real
hardware.

**Can it maintain thousands of permission-specific versions of that feed?**
That depends entirely on whether the permission model has reusable scopes. A
thousand per-user Top-Ks over shared workspace-scoped candidates cost about
2.7 MiB each and come up in under ten seconds. A thousand per-user Top-Ks
behind an arbitrary issue-level ACL would need on the order of 200 GiB, and
the hundred-subscriber point exhausted a 16 GiB machine. Between those two
sits the same distinction the SQL makes: what can be computed once for many
users, and what cannot.

The practical shape that follows: maintain shared, scope-keyed feeds in
Materialize; let subscribers combine and re-rank a bounded candidate set;
and if the permission model is genuinely per-row-per-user, expect to solve it
outside the maintained view rather than by adding one dataflow per user.

## Follow-ups

- Rerun on hardware where the write generator is not competing with the
  dataflow layer for four cores, to find where a single shared feed actually
  stops keeping up.
- Point the write load at the workspaces and users the subscriber fleet is
  watching, so filtered and personalized forms produce enough delivered rows
  to have meaningful latency percentiles.
- Replace the Python subscriber fleet with a client that does not decode every
  row, so delivery latency stays measurable past a few hundred subscribers.
- Sweep the subscriber fleet against a cluster that does not maintain the
  feed, to separate sink cost from the freshness degradation seen here.

## References

- Code: [`test/feed-benchmark/mzcompose.py`](../../../test/feed-benchmark/mzcompose.py)
- Harness README: [`test/feed-benchmark/README.md`](../../../test/feed-benchmark/README.md)
- Raw results, including the optimized plan of every variant:
  [`view_phase.json`](./static/20260827_feed_benchmark_first_numbers/view_phase.json)
  and
  [`subscription_phase.json`](./static/20260827_feed_benchmark_first_numbers/subscription_phase.json).
  Render either as the tables above with
  `bin/mzcompose --find feed-benchmark run default --summarize <file>`.
