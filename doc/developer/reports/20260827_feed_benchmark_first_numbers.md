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
- The subscription sweep was first run against a serving cluster carrying no
  indexes, which is a misconfiguration rather than a baseline. Both sets of
  numbers are kept below, because the difference between them is the most
  useful thing this benchmark found.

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

### One view holding every user's feed is the most expensive variant

`acl_topk_per_user` maintains all 10,000 users' personalized top-100 feeds in
one view. (This is the *view* phase's verdict on ACL personalization. The
subscription phase asks the same question with one dataflow per user and gets
a different answer once the join inputs are indexed; see "The cost per
subscriber depends on what the cluster lets it share".) It is the most expensive variant on every axis: 32.6 s to hydrate,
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

## Results — how hydration scales

The numbers above are one dataset size. Hydration is paid again on every
replica restart, cluster resize, and upgrade, so its slope matters more than
its value at any one point. Two variants, five sizes, with `authors` and
`tags` held fixed so the only thing growing is the feed's own input
(`issue_tags` grows with it at five per issue).

| issues | `topk_ids` hydrate | restart | arrangement | `topk_then_enrich` hydrate | restart | arrangement |
|---|---|---|---|---|---|---|
| 250,000 | 1.7 s | 1.9 s | 17 MiB | 3.8 s | 3.7 s | 57 MiB |
| 500,000 | 4.0 s | 3.7 s | 32 MiB | 6.7 s | 5.8 s | 107 MiB |
| 1,000,000 | 5.1 s | 6.1 s | 56 MiB | 13.1 s | 12.8 s | 197 MiB |
| 2,000,000 | 13.6 s | 11.5 s | 145 MiB | 31.0 s | 27.9 s | 460 MiB |
| 4,000,000 | 22.0 s | 22.8 s | 275 MiB | 69.8 s | 67.3 s | 899 MiB |

A power-law fit over the 16× range gives `topk_ids` an exponent of **0.92**
and `topk_then_enrich` **1.06**. Both are linear within the noise of a shared
four-core box. There is no hidden blowup in the Top-K hierarchy: per issue,
hydration costs a roughly constant 5-8 µs for the bare Top-K and 13-17 µs with
the enrichment joins, at every size measured. Arrangement bytes are linear to
three digits (17 → 275 MiB and 57 → 899 MiB, against a 16× data increase).

Extrapolating the enriched fit: **~171 s at 10M issues**, ~33 min at 100M. The
first is a mild extrapolation and I would believe it to within a factor; the
second is a fit over a 16× range stretched 25× further and should be read as
"tens of minutes", not as a number.

Restart tracks first hydration at every size (22.0 vs 22.8 s, 69.8 vs 67.3 s).
Whatever it costs to build, it costs that again every time a replica comes
back.

### Hydration needs several times the steady-state memory

| issues | peak during hydration | idle after | transient | ratio |
|---|---|---|---|---|
| 250,000 | 600 MiB | 450 MiB | 150 MiB | 1.3× |
| 500,000 | 1036 MiB | 597 MiB | 438 MiB | 1.7× |
| 1,000,000 | 1686 MiB | 724 MiB | 961 MiB | 2.3× |
| 2,000,000 | 3369 MiB | 1017 MiB | 2352 MiB | 3.3× |
| 4,000,000 | 5914 MiB | 1499 MiB | 4416 MiB | 3.9× |

`topk_then_enrich`, peak and steady memory of the cluster during and after
hydration. The transient grows at least as fast as the data while the steady
footprint grows more slowly (a fixed ~300 MiB of cluster overhead washing
out), so the gap widens: at 4M issues, building the view needs about four
times the memory holding it does.

That is the number to size a replica against, and it is not the number
`mz_dataflow_arrangement_sizes` reports once things settle. It also compounds
with restarts: a replica that dies under memory pressure needs *more* memory
to come back than it was using when it died.

## Results — many subscribers

The subscription sweep ran on a second dataset, identical except for 1,000
workspaces instead of 10,000, so the per-workspace Top-K discriminates. Each
form starts with a zero-subscriber run under the same write load, and the
sweep stops at the first count where not every subscriber comes up. Write load
10 rows/s, 20 s windows.

The table below is the **unindexed serving cluster**, which is how this sweep
was first run and which turns out to be the wrong way to run it. The section
after it reruns the two personalized forms with the join inputs indexed, and
that is the configuration to read for the architectural question.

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

### The cost per subscriber depends on what the cluster lets it share

The first pass of this sweep ran against a serving cluster with **no indexes
on it**, and produced a cliff: `acl_topk` cost 180-270 MiB per subscriber, ten
subscribers took the replica to 3.1 GiB, and a hundred exhausted the machine's
15.7 GiB without completing. That number was a property of the harness, not of
Materialize. Without an index, each subscriber's dataflow has to build its own
arrangement of `issues` to join against, so a thousand subscribers meant a
thousand copies of a million rows.

Indexing the relations the subscriber queries join, on the serving cluster
(`issues (id)` and `issue_acl (user_id)`, 7.7 s to build between them), lets every
subscriber dataflow import one shared arrangement and keep only its own Top-K
state. The same sweep then looks like this:

| form | N | per subscriber, no serving index | per subscriber, indexed |
|---|---|---|---|
| `acl_topk` | 1 | 268.5 MiB | 67.8 MiB |
| `acl_topk` | 10 | 179.7 MiB | 11.8 MiB |
| `acl_topk` | 100 | *machine exhausted, did not complete* | 5.7 MiB |
| `acl_topk` | 1000 | — | 3.9 MiB |
| `membership_topk` | 1 | 78.6 MiB | 60.4 MiB |
| `membership_topk` | 10 | 15.3 MiB | 18.4 MiB |
| `membership_topk` | 100 | 10.1 MiB | 11.4 MiB |
| `membership_topk` | 1000 | 2.7 MiB | 3.6 MiB |

Per subscriber is `(peak - idle) / N` within each measurement, so at N of 1 and
10 it is mostly fixed cost and RSS noise; the marginal cost is what the large-N
rows show.

Two things to read out of this. First, **a thousand per-user Top-Ks behind an
arbitrary issue-level ACL run on one four-worker replica at about 3.9 MiB
each**, 5.1 GiB in total, installed in 6.7 s. The permission model that was
supposed to be the cliff is within 10% of the one that was supposed to be
affordable.

Second, the shape of the curve is the diagnostic. Indexed, per-subscriber cost
*falls* as the fleet grows (67.8 → 11.8 → 5.7 → 3.9 MiB): a fixed cost
amortizing over a shared arrangement. Unindexed, it does not fall (268 → 180
MiB): every subscriber is paying for its own copy. If you are sizing a fleet
of subscriptions and the per-subscriber number is not dropping with N, you have
a missing index, not a scaling limit.

`membership_topk` barely moved, which is the control that makes the story
coherent: it joins a small maintained view to a 50k-row memberships table, so
there was never a large arrangement to duplicate. It came out slightly worse
indexed, because the cluster now also maintains indexes over the 1M-row and
5M-row relations it does not need.

### Freshness degrades before memory does

At a thousand subscribers the shared view's own materialization lag went to
3.5 s (`direct`), 8.5 s (`workspace_filter`), and 9.4 s (`membership_topk`),
from single-digit milliseconds at zero. On the indexed rerun
`membership_topk` reached 19 s, worse rather than better: the indexes that
made the ACL form affordable are two more materializations for the same four
workers to tick. Subscriber sinks run on the same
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

**Can one cluster cheaply maintain the shared feed?** Yes, at this scale, and
the cost scales predictably: hydration is linear in the input at 13-17 µs per
issue for the enriched feed, so a million issues take 13 s and ten million
extrapolate to about three minutes. A million issues, enriched with author and
tags, ranked to a top 100, hydrates in 11.6 s and idles at 885 MiB with the
Top-K written first. It absorbs 100
writes/s with 16 ms of lag and hands each change to a subscriber in about a
second, of which half is the timestamp interval. It does not absorb 1000
writes/s on four cores, and this box could not produce much more than 750
writes/s anyway, so where the real ceiling sits is a question for real
hardware.

**Can it maintain thousands of permission-specific versions of that feed?**
Yes, with one condition, and the condition is not the one this report first
concluded. A thousand per-user Top-Ks over reusable workspace-scoped
candidates cost about 3.6 MiB each. A thousand per-user Top-Ks behind an
arbitrary issue-level ACL cost about 3.9 MiB each. Both come up in under seven
seconds and fit on one four-worker replica.

The condition is that the relations those per-user queries join must be
indexed **on the cluster serving the subscriptions**. Without that, every
subscriber builds its own arrangement of whatever it joins, and the arbitrary
ACL design costs 180-270 MiB per subscriber instead of 3.9 MiB — a fifty-fold
difference that looks exactly like an architectural limit and is not one. The
first pass of this benchmark made that mistake and reported the cliff as a
finding.

So the reusable-scope design is not required for feasibility here, though it
remains the better choice for other reasons: it keeps the candidate set
bounded, it is unaffected by how the ACL is shaped, and it does not require a
5M-row ACL arrangement resident on the serving cluster.

What does limit the fan-out on this box is freshness, not memory. A thousand
subscribers put the shared view 9-19 s behind at 1.8-1.9 cores of a
four-worker replica, and no form got close to exhausting memory once the
indexes were there.

The practical shape that follows: maintain shared, scope-keyed feeds; index
the relations subscriber queries join, on the cluster that serves them; put
the subscriptions on a cluster that is not the one maintaining the feed; and
watch the feed's own materialization lag rather than the subscribers'.

## Follow-ups

- Rerun on hardware where the write generator is not competing with the
  dataflow layer for four cores, to find where a single shared feed actually
  stops keeping up.
- Extend the hydration sweep past 4M issues on a machine that can hold it, to
  check whether the linear fit survives another order of magnitude, and
  measure hydration against replica size to see how much of it parallelizes.
- Point the write load at the workspaces and users the subscriber fleet is
  watching, so filtered and personalized forms produce enough delivered rows
  to have meaningful latency percentiles.
- Replace the Python subscriber fleet with a client that does not decode every
  row, so delivery latency stays measurable past a few hundred subscribers.
- Sweep the subscriber fleet against a cluster that does not maintain the
  feed, to separate sink cost from the freshness degradation seen here.
- Push the ACL fan-out past a thousand subscribers now that the indexed
  configuration makes it cheap, to find where it actually stops.

## References

- Code: [`test/feed-benchmark/mzcompose.py`](../../../test/feed-benchmark/mzcompose.py)
- Harness README: [`test/feed-benchmark/README.md`](../../../test/feed-benchmark/README.md)
- Raw results, including the optimized plan of every variant:
  [`view_phase.json`](./static/20260827_feed_benchmark_first_numbers/view_phase.json)
  and
  [`subscription_phase.json`](./static/20260827_feed_benchmark_first_numbers/subscription_phase.json)
  (unindexed serving cluster), and
  [`subscription_phase_indexed.json`](./static/20260827_feed_benchmark_first_numbers/subscription_phase_indexed.json).
  The hydration sweep is `hydration_scaling_<issues>.json` in the same
  directory.
  Render either as the tables above with
  `bin/mzcompose --find feed-benchmark run default --summarize <file>`.
