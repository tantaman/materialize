# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Shared feeds versus personalized feeds.

Models an "issue feed" application: a Top-K over `issues` ordered by
`modified_at`, enriched with author and tag data, plus permission-scoped
variants of that feed, and a fleet of `SUBSCRIBE`s over them.

The benchmark answers two questions that can have different answers:

1. Can one cluster maintain the shared feed cheaply, and how much does the
   shape of the query (Top-K before or after enrichment) matter?
2. What does it cost to maintain many permission-specific versions of that
   feed, one dataflow per subscriber?

Phase 1 (`--phases view`) measures each maintained view variant in isolation:
hydration time, peak and steady memory, cold rehydration after a replica
restart, and behavior under a sustained write load (update-to-delivery
latency, output amplification, materialization lag).

Phase 2 (`--phases subscription`) holds the shared views fixed and sweeps the
subscriber count for four subscription forms, from "all subscribers read the
same collection" to "every subscriber gets its own ACL join and Top-K".

Both phases write one JSON record per measurement to `--record`.
"""

import argparse
import json
import os
import random
import statistics
import subprocess
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import psycopg

from materialize.mzcompose.composition import Composition, WorkflowArgumentParser
from materialize.mzcompose.services.materialized import Materialized
from materialize.ui import UIError

SCHEMA = "feed"
# Cluster holding the maintained views and the subscriber dataflows under
# test. All memory numbers are attributed to this cluster's replica.
BENCH_CLUSTER = "feed_bench"
# Cluster serving the write path. The write generator's `UPDATE` has to read
# the rows it rewrites; giving that read its own cluster (with an index on
# `issues.id`) keeps the arrangement it needs out of the memory being
# measured on BENCH_CLUSTER.
WRITER_CLUSTER = "feed_writer"

SERVICES = [
    Materialized(
        soft_assertions=False,
        sanity_restart=False,
        # A subscriber fleet needs one connection per subscriber, and the
        # point of the sweep is to find where Materialize breaks, not where
        # `max_connections` does.
        additional_system_parameter_defaults={
            "max_connections": "20000",
            "max_clusters": "50",
        },
        # The subscription sweep deliberately walks into resource exhaustion;
        # a clusterd that dies there is a result, not a harness failure.
        propagate_crashes=False,
    )
]


@dataclass(frozen=True)
class Scale:
    """Dataset dimensions. All generated data is a deterministic function of
    these, so two runs at the same scale are comparable."""

    issues: int
    authors: int
    tags: int
    tags_per_issue: int
    workspaces: int
    users: int
    workspaces_per_user: int
    acl_per_issue: int
    topk: int

    @property
    def acl_rows(self) -> int:
        return self.issues * self.acl_per_issue

    @property
    def issues_per_workspace(self) -> int:
        return max(1, self.issues // self.workspaces)

    @property
    def issues_per_user(self) -> int:
        """Issues an average user is allowed to see under the issue-level ACL."""
        return max(1, self.acl_rows // self.users)


def summarize(values: list[float]) -> dict[str, float | int]:
    """Percentile summary of a latency sample, in the unit of `values`."""
    if not values:
        return {"count": 0}
    ordered = sorted(values)

    def pct(p: float) -> float:
        idx = min(len(ordered) - 1, int(round(p / 100 * (len(ordered) - 1))))
        return ordered[idx]

    return {
        "count": len(ordered),
        "min": ordered[0],
        "p50": pct(50),
        "p95": pct(95),
        "p99": pct(99),
        "max": ordered[-1],
        "mean": statistics.fmean(ordered),
    }


def slope_per_second(points: list[tuple[float, float]]) -> float:
    """Least-squares slope of `value` against `seconds`, 0.0 if undetermined.

    Used to tell a lag that is merely high from one that is still growing.
    """
    if len(points) < 3:
        return 0.0
    xs = [p[0] for p in points]
    ys = [p[1] for p in points]
    mean_x = statistics.fmean(xs)
    mean_y = statistics.fmean(ys)
    denom = sum((x - mean_x) ** 2 for x in xs)
    if denom == 0:
        return 0.0
    return sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / denom


class Mz:
    """Connection helpers bound to one Materialize instance."""

    def __init__(self, dsn: str, system_dsn: str) -> None:
        self.dsn = dsn
        # `ALTER SYSTEM` is only accepted from mz_system on the internal port.
        self.system_dsn = system_dsn

    def execute_system(self, sql: str) -> None:
        with psycopg.connect(self.system_dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(sql.encode())

    def connect(
        self, cluster: str | None = None, schema: str = SCHEMA
    ) -> psycopg.Connection:
        conn = psycopg.connect(self.dsn, autocommit=True)
        with conn.cursor() as cur:
            cur.execute(f"SET search_path = {schema}".encode())
            if cluster is not None:
                cur.execute(f"SET cluster = {cluster}".encode())
        return conn

    def execute(self, sql: str, cluster: str | None = None) -> None:
        with self.connect(cluster) as conn, conn.cursor() as cur:
            cur.execute(sql.encode())

    def query(self, sql: str, cluster: str | None = None) -> list[tuple]:
        with self.connect(cluster) as conn, conn.cursor() as cur:
            cur.execute(sql.encode())
            return cur.fetchall()

    def scalar(self, sql: str, cluster: str | None = None) -> Any:
        rows = self.query(sql, cluster)
        return rows[0][0] if rows else None


# ---------------------------------------------------------------------------
# Dataset
# ---------------------------------------------------------------------------

# Statements are issued one at a time: a multi-statement `execute` is an
# implicit transaction, and DDL cannot run inside one.
DDL = [
    "DROP SCHEMA IF EXISTS {schema} CASCADE",
    "CREATE SCHEMA {schema}",
    "CREATE TABLE {schema}.authors (id bigint NOT NULL, name text NOT NULL)",
    "CREATE TABLE {schema}.tags (id bigint NOT NULL, name text NOT NULL)",
    "CREATE TABLE {schema}.workspaces (id bigint NOT NULL, name text NOT NULL)",
    "CREATE TABLE {schema}.users (id bigint NOT NULL, name text NOT NULL)",
    """
    CREATE TABLE {schema}.issues (
        id bigint NOT NULL,
        workspace_id bigint NOT NULL,
        author_id bigint NOT NULL,
        modified_at timestamp NOT NULL,
        title text NOT NULL
    )""",
    "CREATE TABLE {schema}.issue_tags (issue_id bigint NOT NULL, tag_id bigint NOT NULL)",
    """
    CREATE TABLE {schema}.workspace_memberships (
        user_id bigint NOT NULL,
        workspace_id bigint NOT NULL
    )""",
    "CREATE TABLE {schema}.issue_acl (issue_id bigint NOT NULL, user_id bigint NOT NULL)",
]

# Epoch for generated `modified_at` values. Generated issues are spread one
# second apart backwards from it, so the write generator's `now()` writes
# always sort above the generated population and really do enter the feed.
EPOCH = "2020-01-01 00:00:00"


def load_dataset(mz: Mz, scale: Scale, chunk: int) -> dict[str, Any]:
    """Create and populate the dataset, returning per-table load timings.

    Rows are generated inside Materialize from `generate_series`, in chunks,
    because a single multi-million-row `INSERT` is one oversized write
    transaction.
    """
    timings: dict[str, Any] = {}

    def timed(label: str, fn: Callable[[], None]) -> None:
        start = time.time()
        fn()
        timings[label] = round(time.time() - start, 3)
        print(f"  {label}: {timings[label]}s")

    for statement in DDL:
        mz.execute(statement.format(schema=SCHEMA), cluster=WRITER_CLUSTER)

    def insert_chunked(table: str, total: int, select: str) -> None:
        """Run `INSERT INTO table SELECT ...` over `generate_series(lo, hi) i`."""
        with mz.connect(WRITER_CLUSTER) as conn, conn.cursor() as cur:
            lo = 1
            while lo <= total:
                hi = min(total, lo + chunk - 1)
                cur.execute(
                    f"INSERT INTO {table} {select.format(lo=lo, hi=hi)}".encode()
                )
                lo = hi + 1

    timed(
        "authors",
        lambda: insert_chunked(
            "authors",
            scale.authors,
            "SELECT i, 'author ' || i FROM generate_series({lo}, {hi}) i",
        ),
    )
    timed(
        "tags",
        lambda: insert_chunked(
            "tags",
            scale.tags,
            "SELECT i, 'tag ' || i FROM generate_series({lo}, {hi}) i",
        ),
    )
    timed(
        "workspaces",
        lambda: insert_chunked(
            "workspaces",
            scale.workspaces,
            "SELECT i, 'workspace ' || i FROM generate_series({lo}, {hi}) i",
        ),
    )
    timed(
        "users",
        lambda: insert_chunked(
            "users",
            scale.users,
            "SELECT i, 'user ' || i FROM generate_series({lo}, {hi}) i",
        ),
    )
    # `i * 7919 % issues` scatters issues across the `modified_at` order so
    # that the feed's Top-K is not a contiguous id range. `generate_series`
    # yields `int4`, so every product is taken in `bigint` to keep the
    # scattering multipliers from overflowing.
    timed(
        "issues",
        lambda: insert_chunked(
            "issues",
            scale.issues,
            f"""SELECT
                    i,
                    1 + (i % {scale.workspaces}),
                    1 + (i % {scale.authors}),
                    '{EPOCH}'::timestamp
                        - (((i::bigint * 7919) % {scale.issues})::int * interval '1 second'),
                    'issue ' || i
                FROM generate_series({{lo}}, {{hi}}) i""",
        ),
    )
    timed(
        "issue_tags",
        lambda: insert_chunked(
            "issue_tags",
            scale.issues,
            f"""SELECT i, 1 + ((i::bigint * 31 + k * 17) % {scale.tags})
                FROM generate_series({{lo}}, {{hi}}) i,
                     generate_series(0, {scale.tags_per_issue - 1}) k""",
        ),
    )
    timed(
        "workspace_memberships",
        lambda: insert_chunked(
            "workspace_memberships",
            scale.users,
            f"""SELECT u, 1 + ((u::bigint * 13 + k * 7) % {scale.workspaces})
                FROM generate_series({{lo}}, {{hi}}) u,
                     generate_series(0, {scale.workspaces_per_user - 1}) k""",
        ),
    )
    # Arbitrary issue-level ACL: every issue is visible to `acl_per_issue`
    # users picked by a hash of the issue id, so no user's allowed set is a
    # prefix, a workspace, or any other reusable scope.
    timed(
        "issue_acl",
        lambda: insert_chunked(
            "issue_acl",
            scale.issues,
            f"""SELECT i, 1 + ((i::bigint * 37 + k * 11) % {scale.users})
                FROM generate_series({{lo}}, {{hi}}) i,
                     generate_series(0, {scale.acl_per_issue - 1}) k""",
        ),
    )
    # The write path rewrites rows by id range; serve that read from an index
    # on the writer cluster rather than a persist scan of the whole table.
    timed(
        "issues_by_id index",
        lambda: mz.execute(
            f"CREATE INDEX issues_by_id ON {SCHEMA}.issues (id)", WRITER_CLUSTER
        ),
    )
    return timings


def verify_dataset(mz: Mz, scale: Scale) -> dict[str, int]:
    """Check a reused dataset against the requested scale, raising on drift.

    `--skip-load` trusts whatever is already in the schema. A dataset left
    behind by a run at a different scale silently rescales every query built
    from `Scale`: group-size hints, the workspace a subscriber filters on, the
    user it personalizes for. The measurements that come out look like
    findings rather than like a mistake, so refuse to produce them.
    """
    expected = {
        "issues": scale.issues,
        "authors": scale.authors,
        "tags": scale.tags,
        "workspaces": scale.workspaces,
        "users": scale.users,
        "issue_tags": scale.issues * scale.tags_per_issue,
        "issue_acl": scale.issues * scale.acl_per_issue,
    }
    counts = {}
    for table in expected:
        try:
            counts[table] = int(
                mz.scalar(f"SELECT count(*) FROM {SCHEMA}.{table}", WRITER_CLUSTER)
            )
        except Exception as e:
            raise UIError(
                f"cannot read {SCHEMA}.{table}: {e}."
                " Drop --skip-load to build the dataset."
            )
    drift = {t: (counts[t], n) for t, n in expected.items() if counts[t] != n}
    if drift:
        detail = ", ".join(
            f"{t} has {got} rows, expected {want}" for t, (got, want) in drift.items()
        )
        raise UIError(
            f"the dataset in schema {SCHEMA} does not match the requested"
            f" scale: {detail}. Drop --skip-load to rebuild it, or pass the"
            " scale flags the existing dataset was built with."
        )
    return counts


# ---------------------------------------------------------------------------
# View variants
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ViewVariant:
    key: str
    question: str
    # Builds `CREATE MATERIALIZED VIEW <name> AS ...` for a scale.
    sql: Callable[[Scale], str]


def _topk_ids(s: Scale) -> str:
    return f"""
        SELECT id, modified_at
        FROM issues
        OPTIONS (LIMIT INPUT GROUP SIZE = {s.issues})
        ORDER BY modified_at DESC, id DESC
        LIMIT {s.topk}"""


def _topk_then_enrich(s: Scale) -> str:
    return f"""
        WITH recent AS (
            SELECT id, workspace_id, author_id, modified_at, title
            FROM issues
            OPTIONS (LIMIT INPUT GROUP SIZE = {s.issues})
            ORDER BY modified_at DESC, id DESC
            LIMIT {s.topk}
        )
        SELECT r.id, r.workspace_id, r.modified_at, r.title,
               a.name AS author_name, t.tag_names
        FROM recent r
        JOIN authors a ON a.id = r.author_id
        LEFT JOIN LATERAL (
            SELECT string_agg(tags.name, ',') AS tag_names
            FROM issue_tags
            JOIN tags ON tags.id = issue_tags.tag_id
            WHERE issue_tags.issue_id = r.id
        ) t ON true"""


def _enrich_then_topk(s: Scale) -> str:
    return f"""
        WITH enriched AS (
            SELECT i.id, i.workspace_id, i.modified_at, i.title,
                   a.name AS author_name, t.tag_names
            FROM issues i
            JOIN authors a ON a.id = i.author_id
            LEFT JOIN (
                SELECT issue_tags.issue_id, string_agg(tags.name, ',') AS tag_names
                FROM issue_tags
                JOIN tags ON tags.id = issue_tags.tag_id
                GROUP BY issue_tags.issue_id
            ) t ON t.issue_id = i.id
        )
        SELECT *
        FROM enriched
        OPTIONS (LIMIT INPUT GROUP SIZE = {s.issues})
        ORDER BY modified_at DESC, id DESC
        LIMIT {s.topk}"""


def _topk_per_workspace(s: Scale) -> str:
    return f"""
        SELECT w.id AS workspace_id, r.id, r.author_id, r.modified_at, r.title
        FROM workspaces w,
        LATERAL (
            SELECT i.id, i.author_id, i.modified_at, i.title
            FROM issues i
            WHERE i.workspace_id = w.id
            OPTIONS (LIMIT INPUT GROUP SIZE = {s.issues_per_workspace})
            ORDER BY i.modified_at DESC, i.id DESC
            LIMIT {s.topk}
        ) r"""


def _acl_topk_per_user(s: Scale) -> str:
    return f"""
        SELECT u.id AS user_id, r.id, r.modified_at
        FROM users u,
        LATERAL (
            SELECT i.id, i.modified_at
            FROM issue_acl a
            JOIN issues i ON i.id = a.issue_id
            WHERE a.user_id = u.id
            OPTIONS (LIMIT INPUT GROUP SIZE = {s.issues_per_user})
            ORDER BY i.modified_at DESC, i.id DESC
            LIMIT {s.topk}
        ) r"""


VIEW_VARIANTS: dict[str, ViewVariant] = {
    v.key: v
    for v in [
        ViewVariant(
            "topk_ids",
            "Raw cost of the maintained Top-K, with no enrichment at all.",
            _topk_ids,
        ),
        ViewVariant(
            "topk_then_enrich",
            "Best plausible shared feed: rank first, join author and tags for K rows.",
            _topk_then_enrich,
        ),
        ViewVariant(
            "enrich_then_topk",
            "Deliberately bad control: enrich the whole population, then rank.",
            _enrich_then_topk,
        ),
        ViewVariant(
            "topk_per_workspace",
            "Reusable permission scope: Top-K per workspace, combined per user later.",
            _topk_per_workspace,
        ),
        ViewVariant(
            "acl_topk_per_user",
            "Arbitrary issue-level ACL joined before a per-user Top-K, all users in one view.",
            _acl_topk_per_user,
        ),
    ]
}


# ---------------------------------------------------------------------------
# Subscription forms
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SubscriptionForm:
    key: str
    question: str
    # Views (by variant key) that must exist before the form can be run.
    requires: tuple[str, ...]
    # Builds the SUBSCRIBE body for subscriber `n`.
    sql: Callable[[Scale, int], str]


def _sub_direct(s: Scale, n: int) -> str:
    return "TO topk_then_enrich"


def _sub_workspace(s: Scale, n: int) -> str:
    workspace = 1 + (n % s.workspaces)
    return f"""(
        SELECT workspace_id, id, modified_at
        FROM topk_per_workspace
        WHERE workspace_id = {workspace}
    )"""


def _sub_membership(s: Scale, n: int) -> str:
    user = 1 + (n % s.users)
    return f"""(
        SELECT c.id, c.modified_at
        FROM topk_per_workspace c
        JOIN workspace_memberships m ON m.workspace_id = c.workspace_id
        WHERE m.user_id = {user}
        OPTIONS (LIMIT INPUT GROUP SIZE = {s.workspaces_per_user * s.topk})
        ORDER BY c.modified_at DESC, c.id DESC
        LIMIT {s.topk}
    )"""


def _sub_acl(s: Scale, n: int) -> str:
    user = 1 + (n % s.users)
    return f"""(
        SELECT i.id, i.modified_at
        FROM issue_acl a
        JOIN issues i ON i.id = a.issue_id
        WHERE a.user_id = {user}
        OPTIONS (LIMIT INPUT GROUP SIZE = {s.issues_per_user})
        ORDER BY i.modified_at DESC, i.id DESC
        LIMIT {s.topk}
    )"""


SUBSCRIPTION_FORMS: dict[str, SubscriptionForm] = {
    f.key: f
    for f in [
        SubscriptionForm(
            "direct",
            "N identical subscriptions to one already-maintained collection.",
            ("topk_then_enrich",),
            _sub_direct,
        ),
        SubscriptionForm(
            "workspace_filter",
            "N filtered subscriptions sharing the maintained per-workspace feed.",
            ("topk_per_workspace",),
            _sub_workspace,
        ),
        SubscriptionForm(
            "membership_topk",
            "N per-user Top-K subscriptions over reusable workspace-scoped candidates.",
            ("topk_per_workspace",),
            _sub_membership,
        ),
        SubscriptionForm(
            "acl_topk",
            "N per-user subscriptions each joining an arbitrary ACL before its Top-K.",
            (),
            _sub_acl,
        ),
    ]
}


# ---------------------------------------------------------------------------
# Instrumentation
# ---------------------------------------------------------------------------


# One line per process, per sample: process name, the cluster it belongs to
# (clusterd processes carry their cluster in the otel resource arguments;
# environmentd carries none), RSS in kB, and cumulative CPU in clock ticks.
# The CPU fields of `/proc/pid/stat` are counted from the character after the
# comm field's closing parenthesis, because comm itself can contain spaces.
PROBE_SCRIPT = r"""
while :; do
  echo "BEGIN $(date +%s.%N)"
  for p in /proc/[0-9]*; do
    [ -r "$p/status" ] || continue
    comm=$(cat "$p/comm" 2>/dev/null) || continue
    rss=$(sed -n 's/^VmRSS:[[:space:]]*\([0-9]*\).*/\1/p' "$p/status" 2>/dev/null)
    [ -n "$rss" ] || continue
    cluster=$(tr '\0' '\n' < "$p/cmdline" 2>/dev/null |
      sed -n 's/^--opentelemetry-resource=cluster_id=//p' | head -1)
    stat=$(cat "$p/stat" 2>/dev/null) || continue
    cpu=$(echo "${stat#*) }" | awk '{print $12 + $13}')
    echo "$comm ${cluster:--} $rss ${cpu:-0}"
  done
  echo "END"
  sleep INTERVAL
done
"""


# Clock ticks per second, as reported by `/proc`. Constant at 100 on Linux.
CLOCK_TICKS = 100


@dataclass
class ProcessSample:
    at: float
    environmentd: int
    clusterd_total: int
    by_cluster: dict[str, int]
    environmentd_cpu_ticks: int
    cpu_ticks_by_cluster: dict[str, int]


class ProcessProbe:
    """Continuous RSS and CPU sampling from inside the materialized container.

    environmentd and every clusterd share one container, so a container-level
    number cannot separate the adapter's memory from the dataflow layer's, and
    a cluster-level number cannot come from the container at all. Reading
    `/proc` and attributing each clusterd to the cluster id it was started
    with gives both.

    `mz_cluster_replica_metrics` reports the same thing, but only as often as
    the orchestrator scrapes it, which is too coarse to catch a hydration
    peak.

    One long-lived `docker exec` samples on the container's own schedule; a
    fresh `exec` per sample would cost more than the sample.
    """

    def __init__(self, composition: Composition, interval: float = 0.5) -> None:
        self.container = f"{composition.project_name}-materialized-1"
        self.interval = interval
        self.samples: list[ProcessSample] = []
        self._lock = threading.Lock()
        self._proc: subprocess.Popen | None = None
        self._thread: threading.Thread | None = None

    def _run(self) -> None:
        assert self._proc is not None and self._proc.stdout is not None
        at = 0.0
        envd = 0
        envd_cpu = 0
        clusterd = 0
        by_cluster: dict[str, int] = {}
        cpu_by_cluster: dict[str, int] = {}
        for raw in self._proc.stdout:
            line = raw.strip()
            if line.startswith("BEGIN"):
                at = float(line.split()[1])
                envd = envd_cpu = clusterd = 0
                by_cluster, cpu_by_cluster = {}, {}
                continue
            if line == "END":
                with self._lock:
                    self.samples.append(
                        ProcessSample(
                            at,
                            envd,
                            clusterd,
                            dict(by_cluster),
                            envd_cpu,
                            dict(cpu_by_cluster),
                        )
                    )
                continue
            parts = line.split()
            if len(parts) != 4 or not parts[2].isdigit() or not parts[3].isdigit():
                continue
            comm, cluster = parts[0], parts[1]
            rss, cpu = int(parts[2]) * 1024, int(parts[3])
            if comm == "environmentd":
                envd += rss
                envd_cpu += cpu
            elif comm == "clusterd":
                clusterd += rss
                if cluster != "-":
                    by_cluster[cluster] = by_cluster.get(cluster, 0) + rss
                    cpu_by_cluster[cluster] = cpu_by_cluster.get(cluster, 0) + cpu

    def start(self) -> None:
        self._proc = subprocess.Popen(
            [
                "docker",
                "exec",
                self.container,
                "sh",
                "-c",
                PROBE_SCRIPT.replace("INTERVAL", str(self.interval)),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        self.wait_for_sample()

    def stop(self) -> None:
        if self._proc is not None:
            self._proc.terminate()
            self._proc = None

    def wait_for_sample(self, timeout: float = 30.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._lock:
                if self.samples:
                    return
            time.sleep(0.2)
        raise RuntimeError("memory probe produced no samples")

    def mark(self) -> int:
        with self._lock:
            return len(self.samples)

    def summary(self, mark: int, cluster_id: str | None) -> dict[str, Any]:
        """Peak and final memory over the samples taken since `mark`."""
        with self._lock:
            window = self.samples[mark:] or self.samples[-1:]
        if not window:
            return {}
        cluster = [s.by_cluster.get(cluster_id or "", 0) for s in window]
        elapsed = window[-1].at - window[0].at
        # CPU counters only restart when a process does; a replica restart
        # inside the window would make the difference negative.
        cluster_cpu = [s.cpu_ticks_by_cluster.get(cluster_id or "", 0) for s in window]
        return {
            "samples": len(window),
            "window_s": round(elapsed, 2),
            "environmentd_peak_bytes": max(s.environmentd for s in window),
            "environmentd_final_bytes": window[-1].environmentd,
            "clusterd_total_peak_bytes": max(s.clusterd_total for s in window),
            "clusterd_total_final_bytes": window[-1].clusterd_total,
            "cluster_peak_bytes": max(cluster) if cluster_id else None,
            "cluster_final_bytes": cluster[-1] if cluster_id else None,
            "cluster_cpu_seconds": (
                max(0.0, (cluster_cpu[-1] - cluster_cpu[0]) / CLOCK_TICKS)
                if cluster_id
                else None
            ),
            "environmentd_cpu_seconds": max(
                0.0,
                (window[-1].environmentd_cpu_ticks - window[0].environmentd_cpu_ticks)
                / CLOCK_TICKS,
            ),
            "cluster_cpu_utilization": (
                round(
                    max(0.0, (cluster_cpu[-1] - cluster_cpu[0]) / CLOCK_TICKS)
                    / elapsed,
                    3,
                )
                if cluster_id and elapsed > 0
                else None
            ),
        }

    def latest(self) -> ProcessSample:
        with self._lock:
            return self.samples[-1]


class LagProbe:
    """Polls `mz_materialization_lag` for the objects under test.

    Runs on `mz_catalog_server` so that polling does not add work to the
    cluster being measured.
    """

    def __init__(self, mz: Mz, names: list[str], interval: float = 1.0) -> None:
        self.mz = mz
        self.names = names
        self.interval = interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.start_time = 0.0
        self.lag_ms: list[tuple[float, float]] = []
        self.errors: list[str] = []

    def _sql(self) -> str:
        names = ", ".join(f"'{n}'" for n in self.names)
        return f"""
            SELECT coalesce(max(extract(epoch FROM l.local_lag) * 1000), 0)
            FROM mz_internal.mz_materialization_lag l
            JOIN mz_objects o ON o.id = l.object_id
            JOIN mz_schemas s ON s.id = o.schema_id
            WHERE s.name = '{SCHEMA}' AND o.name IN ({names})"""

    def _run(self) -> None:
        with self.mz.connect("mz_catalog_server") as conn, conn.cursor() as cur:
            while not self._stop.is_set():
                try:
                    cur.execute(self._sql().encode())
                    row = cur.fetchone()
                    if row is not None:
                        self.lag_ms.append(
                            (time.time() - self.start_time, float(row[0]))
                        )
                except Exception as e:
                    self.errors.append(str(e))
                self._stop.wait(self.interval)

    def __enter__(self) -> "LagProbe":
        self.start_time = time.time()
        if self.names:
            self._thread = threading.Thread(target=self._run, daemon=True)
            self._thread.start()
        return self

    def __exit__(self, *args: Any) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=30)

    def summary(self) -> dict[str, Any]:
        return {
            "lag_max_ms": max((v for _, v in self.lag_ms), default=None),
            "lag_final_ms": self.lag_ms[-1][1] if self.lag_ms else None,
            "lag_slope_ms_per_s": round(slope_per_second(self.lag_ms), 3),
            "sample_errors": self.errors[:3],
        }


class WriteLoad:
    """Rewrites `issues.modified_at` at a target row rate.

    Every rewritten row gets `now()`, so every write lands at the top of the
    feed. That is the worst case for a `modified_at DESC` Top-K and the
    honest one for a "recently touched" feed: each write both inserts into
    and retracts from the maintained result.

    Rows are addressed by a literal `IN` list. That is the only form the
    writer cluster's index actually serves as lookups: a range predicate
    (`id >= a AND id < b`) and a parameterized `id = ANY($1)` both fall back
    to scanning the whole arrangement, which at a million issues costs
    seconds per statement and caps the load generator an order of magnitude
    below the rates being asked for.
    """

    def __init__(
        self,
        mz: Mz,
        scale: Scale,
        rows_per_second: int,
        writers: int = 2,
        statements_per_second: int = 10,
    ) -> None:
        self.mz = mz
        self.scale = scale
        self.rows_per_second = rows_per_second
        self.writers = writers
        self.batch = max(1, rows_per_second // (statements_per_second * writers))
        self.interval = (self.batch * writers) / max(1, rows_per_second)
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._lock = threading.Lock()
        self.rows_written = 0
        self.statements = 0
        self.errors: list[str] = []
        self.statement_ms: list[float] = []
        self.duration = 0.0

    def _run(self, seed: int) -> None:
        rng = random.Random(seed)
        try:
            conn = self.mz.connect(WRITER_CLUSTER)
        except Exception as e:
            with self._lock:
                self.errors.append(f"connect: {e}")
            return
        with conn, conn.cursor() as cur:
            next_at = time.time()
            while not self._stop.is_set():
                ids = ",".join(
                    str(i)
                    for i in rng.sample(range(1, self.scale.issues + 1), self.batch)
                )
                start = time.time()
                try:
                    cur.execute(
                        f"UPDATE issues SET modified_at = now() WHERE id IN ({ids})".encode()
                    )
                    elapsed = (time.time() - start) * 1000
                    with self._lock:
                        self.rows_written += self.batch
                        self.statements += 1
                        self.statement_ms.append(elapsed)
                except Exception as e:
                    with self._lock:
                        self.errors.append(str(e))
                    if len(self.errors) > 20:
                        return
                next_at += self.interval
                delay = next_at - time.time()
                if delay > 0:
                    self._stop.wait(delay)
                else:
                    # Behind the target rate; keep going without catching up.
                    next_at = time.time()

    def __enter__(self) -> "WriteLoad":
        self._start = time.time()
        for i in range(self.writers):
            t = threading.Thread(target=self._run, args=(i,), daemon=True)
            t.start()
            self._threads.append(t)
        return self

    def __exit__(self, *args: Any) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=60)
        self.duration = time.time() - self._start

    def summary(self) -> dict[str, Any]:
        return {
            "target_rows_per_second": self.rows_per_second,
            "achieved_rows_per_second": (
                round(self.rows_written / self.duration, 1) if self.duration else 0
            ),
            "rows_written": self.rows_written,
            "statements": self.statements,
            "batch_rows": self.batch,
            "statement_ms": summarize(self.statement_ms),
            "errors": self.errors[:3],
            "error_count": len(self.errors),
        }


class Subscriber:
    """One `SUBSCRIBE`, its own connection, its own thread.

    Records the delivery latency of every data row it receives, measured
    from the row's `mz_timestamp` (when the write became visible) to local
    arrival, and counts insertions and retractions separately so that output
    amplification per input write can be computed.
    """

    def __init__(self, mz: Mz, cluster: str, body: str, snapshot: bool) -> None:
        self.mz = mz
        self.cluster = cluster
        self.body = body
        self.snapshot = snapshot
        self.ready = threading.Event()
        self.failed: str | None = None
        self.connect_s: float | None = None
        self.first_progress_s: float | None = None
        self.inserts = 0
        self.retracts = 0
        self.latencies_ms: list[float] = []
        self.measuring = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._conn: psycopg.Connection | None = None

    def start(self) -> None:
        self._thread.start()

    def _run(self) -> None:
        started = time.time()
        try:
            conn = self.mz.connect(self.cluster)
            self._conn = conn
            self.connect_s = time.time() - started
            snapshot = "true" if self.snapshot else "false"
            sql = f"SUBSCRIBE {self.body} " f"WITH (SNAPSHOT = {snapshot}, PROGRESS)"
            with conn.cursor() as cur:
                for row in cur.stream(sql.encode()):
                    now = time.time()
                    ts, progressed, diff = row[0], row[1], row[2]
                    if progressed:
                        if self.first_progress_s is None:
                            self.first_progress_s = now - started
                            self.ready.set()
                        if self._stop.is_set():
                            break
                        continue
                    if self.measuring:
                        self.latencies_ms.append(now * 1000 - float(ts))
                        if diff is not None and int(diff) > 0:
                            self.inserts += int(diff)
                        elif diff is not None:
                            self.retracts += -int(diff)
        except Exception as e:
            # A connection closed by `stop` surfaces here as a read error;
            # that is teardown, not a subscription that failed.
            if not self._stop.is_set():
                self.failed = str(e)
        finally:
            self.ready.set()

    def stop(self) -> None:
        """Close the connection out from under the streaming thread.

        Closing is what ends the subscription; a `cancel` first would be
        tidier but costs a fresh connection and round trip per subscriber,
        which at a fleet of thousands takes longer than the measurement.
        """
        self._stop.set()
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass


# Thread stack for subscriber threads. The default 8 MiB stack is virtual
# memory the fleet never touches, but a machine with strict overcommit
# accounting refuses the mapping: 1000 subscribers ask for 8 GiB of address
# space and thread creation fails, taking libpq down with it.
SUBSCRIBER_STACK_BYTES = 512 * 1024


class SubscriberFleet:
    """A fixed-size fleet of subscribers, started in bounded waves."""

    def __init__(
        self,
        mz: Mz,
        cluster: str,
        form: SubscriptionForm,
        scale: Scale,
        count: int,
        snapshot: bool,
        ready_timeout: float,
        wave: int = 50,
    ) -> None:
        self.mz = mz
        self.cluster = cluster
        self.form = form
        self.scale = scale
        self.count = count
        self.snapshot = snapshot
        self.ready_timeout = ready_timeout
        self.wave = wave
        self.subscribers: list[Subscriber] = []
        self.startup_s = 0.0
        self.ready_count = 0
        # Set when the fleet could not be established for a reason on this
        # side of the connection, which is not a finding about Materialize.
        self.harness_limited = False

    def start(self) -> None:
        start = time.time()
        previous_stack = threading.stack_size(SUBSCRIBER_STACK_BYTES)
        try:
            for base in range(0, self.count, self.wave):
                batch = [
                    Subscriber(
                        self.mz,
                        self.cluster,
                        self.form.sql(self.scale, n),
                        self.snapshot,
                    )
                    for n in range(base, min(self.count, base + self.wave))
                ]
                self.subscribers.extend(batch)
                for s in batch:
                    try:
                        s.start()
                    except RuntimeError as e:
                        # Out of threads, not out of Materialize. Record it as
                        # what it is and stop growing the fleet.
                        s.failed = f"harness: {e}"
                        self.harness_limited = True
                if self.harness_limited:
                    break
                deadline = time.time() + self.ready_timeout
                for s in batch:
                    s.ready.wait(timeout=max(0.0, deadline - time.time()))
                if self.count > self.wave:
                    ready = sum(
                        1 for x in self.subscribers if x.first_progress_s is not None
                    )
                    print(f"    {ready}/{self.count} subscribers up", flush=True)
        finally:
            threading.stack_size(previous_stack)
        self.startup_s = time.time() - start
        self.ready_count = sum(
            1 for s in self.subscribers if s.first_progress_s is not None
        )

    def set_measuring(self, on: bool) -> None:
        for s in self.subscribers:
            s.measuring = on

    def stop(self) -> None:
        for s in self.subscribers:
            s.stop()

    def summary(self) -> dict[str, Any]:
        failures = [s.failed for s in self.subscribers if s.failed]
        latencies = [x for s in self.subscribers for x in s.latencies_ms]
        return {
            "requested": self.count,
            "ready": self.ready_count,
            "harness_limited": self.harness_limited,
            "failed": len(failures),
            "failure_examples": sorted(set(failures))[:3],
            "startup_wall_s": round(self.startup_s, 2),
            "startup_per_subscriber_s": summarize(
                [
                    s.first_progress_s
                    for s in self.subscribers
                    if s.first_progress_s is not None
                ]
            ),
            "delivery_latency_ms": summarize(latencies),
            "rows_delivered": sum(s.inserts + s.retracts for s in self.subscribers),
            "inserts": sum(s.inserts for s in self.subscribers),
            "retracts": sum(s.retracts for s in self.subscribers),
        }


# ---------------------------------------------------------------------------
# Measurements
# ---------------------------------------------------------------------------


# Indexes on the serving cluster, created before the subscription phase.
#
# Without them every subscriber's dataflow builds its own arrangement of the
# relations it joins: a per-user ACL subscription arranges all of `issues` for
# itself, which is most of what such a subscription costs. With them the
# dataflow imports one shared arrangement and keeps only its own Top-K state.
# The difference is the difference between "one dataflow per user" being
# affordable and not.
SERVING_INDEXES = [
    ("issues_by_id_serving", "issues (id)"),
    ("issue_acl_by_user_serving", "issue_acl (user_id)"),
]


def create_serving_indexes(mz: Mz, args: argparse.Namespace) -> dict[str, Any]:
    """Build the shared arrangements subscriber dataflows can import."""
    built: dict[str, Any] = {}
    for name, definition in SERVING_INDEXES:
        exists = mz.scalar(
            f"""SELECT count(*) FROM mz_objects o
                JOIN mz_schemas s ON s.id = o.schema_id
                WHERE s.name = '{SCHEMA}' AND o.name = '{name}'""",
            cluster="mz_catalog_server",
        )
        if exists:
            continue
        start = time.time()
        mz.execute(
            f"CREATE INDEX {name} ON {SCHEMA}.{definition}", cluster=BENCH_CLUSTER
        )
        hydrated = wait_hydrated(mz, name, args.hydration_timeout)
        built[name] = {
            "create_s": round(time.time() - start, 2),
            "hydration_s": hydrated,
        }
        print(f"  {name} hydrated in {hydrated}s")
    return built


def object_id(mz: Mz, name: str) -> str:
    row = mz.scalar(
        f"""SELECT o.id FROM mz_objects o
            JOIN mz_schemas s ON s.id = o.schema_id
            WHERE s.name = '{SCHEMA}' AND o.name = '{name}'""",
        cluster="mz_catalog_server",
    )
    assert row is not None, f"object {name} not found"
    return str(row)


def wait_hydrated(mz: Mz, name: str, timeout: float) -> float | None:
    """Seconds until every replica reports the object hydrated, None on timeout.

    `CREATE MATERIALIZED VIEW` returning is not the end of the work: the
    dataflow still has to read the snapshot and build its arrangements.
    """
    oid = object_id(mz, name)
    start = time.time()
    sql = f"""
        SELECT count(*) > 0 AND bool_and(hydrated)
        FROM mz_internal.mz_hydration_statuses
        WHERE object_id = '{oid}'"""
    with mz.connect("mz_catalog_server") as conn, conn.cursor() as cur:
        while time.time() - start < timeout:
            cur.execute(sql.encode())
            row = cur.fetchone()
            if row is not None and row[0]:
                return time.time() - start
            time.sleep(0.2)
    return None


def arrangement_bytes(mz: Mz, name: str) -> dict[str, Any]:
    """Arrangement records and bytes for one dataflow on the bench cluster."""
    rows = mz.query(
        f"""SELECT records, size, capacity, allocations
            FROM mz_introspection.mz_dataflow_arrangement_sizes
            WHERE name = 'Dataflow: materialize.{SCHEMA}.{name}'""",
        cluster=BENCH_CLUSTER,
    )
    if not rows:
        return {}
    records, size, capacity, allocations = rows[0]
    return {
        "records": int(records) if records is not None else None,
        "size_bytes": int(size) if size is not None else None,
        "capacity_bytes": int(capacity) if capacity is not None else None,
        "allocations": int(allocations) if allocations is not None else None,
    }


def dataflow_count(mz: Mz) -> int | None:
    """Dataflows currently installed on the bench cluster.

    Every `SUBSCRIBE` is its own dataflow even when it reads an existing
    collection, so this is the direct check on whether a fan-out of N
    subscribers really costs N dataflows.
    """
    try:
        count = mz.scalar(
            "SELECT count(*) FROM mz_introspection.mz_dataflows", cluster=BENCH_CLUSTER
        )
    except Exception:
        return None
    return int(count) if count is not None else None


def explain_plan(mz: Mz, name: str) -> str:
    rows = mz.query(
        f"EXPLAIN OPTIMIZED PLAN FOR MATERIALIZED VIEW {SCHEMA}.{name}",
        cluster=BENCH_CLUSTER,
    )
    return str(rows[0][0]) if rows else ""


# Operators that neither read nor combine collections; a `TopK` sitting on
# top of them is still ranking whatever they wrap.
PASSTHROUGH_OPERATORS = {"Project", "Map", "Filter", "ArrangeBy", "Negate"}


def topk_inputs(plan: str) -> list[str]:
    """The collection-shaping operator feeding each `TopK` in a plan.

    The whole point of the "rank first" design is that the Top-K reads the
    base relation; if the optimizer left it above the joins instead, the
    measurement is of a different query than the one intended. Text order
    alone does not answer this: with CTEs, an outer `TopK` prints after the
    joins it sits above. Plans are printed as an indented tree, so a `TopK`'s
    input is the next line indented further, skipping the operators that only
    reshape rows.
    """
    inputs: list[str] = []
    lines = plan.splitlines()
    for i, line in enumerate(lines):
        if not line.strip().startswith("TopK"):
            continue
        indent = len(line) - len(line.lstrip())
        for candidate in lines[i + 1 :]:
            body = candidate.strip().rstrip("+").strip()
            if not body:
                continue
            if len(candidate) - len(candidate.lstrip()) <= indent:
                break
            operator = body.split(" ")[0]
            if operator in PASSTHROUGH_OPERATORS:
                continue
            inputs.append(operator)
            break
    return inputs


def quiesce(mz: Mz, names: list[str], timeout: float = 180.0) -> float:
    """Wait for the named materializations to catch up, returning the wait.

    A write load that ended with the views seconds behind is still being
    absorbed; measuring the next thing on top of that backlog measures the
    backlog.
    """
    if not names:
        return 0.0
    quoted = ", ".join(f"'{n}'" for n in names)
    sql = f"""
        SELECT coalesce(max(extract(epoch FROM l.local_lag)), 0)
        FROM mz_internal.mz_materialization_lag l
        JOIN mz_objects o ON o.id = l.object_id
        JOIN mz_schemas s ON s.id = o.schema_id
        WHERE s.name = '{SCHEMA}' AND o.name IN ({quoted})"""
    start = time.time()
    with mz.connect("mz_catalog_server") as conn, conn.cursor() as cur:
        while time.time() - start < timeout:
            cur.execute(sql.encode())
            row = cur.fetchone()
            if row is not None and float(row[0]) < 1.0:
                break
            time.sleep(1.0)
    return round(time.time() - start, 1)


def restart_replica(mz: Mz) -> None:
    """Drop and recreate the bench cluster's replica, forcing cold rebuild."""
    mz.execute(f"ALTER CLUSTER {BENCH_CLUSTER} SET (REPLICATION FACTOR 0)")
    mz.execute(f"ALTER CLUSTER {BENCH_CLUSTER} SET (REPLICATION FACTOR 1)")


@dataclass
class Bench:
    """Everything a measurement needs to reach and observe the instance."""

    composition: Composition
    mz: Mz
    probe: ProcessProbe
    scale: Scale
    args: argparse.Namespace
    bench_cluster_id: str


def measure_view_variant(b: Bench, variant: ViewVariant) -> dict[str, Any]:
    name = variant.key
    mz, args = b.mz, b.args
    result: dict[str, Any] = {
        "phase": "view",
        "variant": name,
        "question": variant.question,
    }
    print(f"--- view variant: {name}")

    create = f"CREATE MATERIALIZED VIEW {SCHEMA}.{name} AS {variant.sql(b.scale)}"
    mark = b.probe.mark()
    start = time.time()
    try:
        mz.execute(create, cluster=BENCH_CLUSTER)
    except Exception as e:
        result["error"] = f"create: {e}"
        return result
    result["create_statement_s"] = round(time.time() - start, 3)
    hydration = wait_hydrated(mz, name, args.hydration_timeout)
    result["hydration_s"] = round(hydration, 3) if hydration is not None else None
    result["hydration_timed_out"] = hydration is None
    time.sleep(args.settle)
    result["hydration_memory"] = b.probe.summary(mark, b.bench_cluster_id)

    if hydration is None:
        print(f"  hydration timed out after {args.hydration_timeout}s")

    plan = explain_plan(mz, name)
    result["plan"] = plan
    result["plan_topk_inputs"] = topk_inputs(plan)
    result["topk_reads_base_relation"] = bool(result["plan_topk_inputs"]) and all(
        i == "ReadStorage" for i in result["plan_topk_inputs"]
    )
    result["arrangement"] = arrangement_bytes(mz, name)
    result["output_rows"] = mz.scalar(
        f"SELECT count(*) FROM {SCHEMA}.{name}", cluster=BENCH_CLUSTER
    )
    print(
        f"  hydration={result['hydration_s']}s"
        f" topk_input={result['plan_topk_inputs']}"
        f" cluster_peak={result['hydration_memory'].get('cluster_peak_bytes')}B"
        f" cluster_idle={result['hydration_memory'].get('cluster_final_bytes')}B"
        f" arrangement={result['arrangement'].get('size_bytes')}B"
        f" rows={result['output_rows']}"
    )

    if args.measure_restart:
        mark = b.probe.mark()
        restart_start = time.time()
        restart_replica(mz)
        rehydration = wait_hydrated(mz, name, args.hydration_timeout)
        result["cold_rehydration_s"] = (
            round(rehydration, 3) if rehydration is not None else None
        )
        result["cold_rehydration_wall_s"] = round(time.time() - restart_start, 3)
        time.sleep(args.settle)
        result["cold_rehydration_memory"] = b.probe.summary(mark, b.bench_cluster_id)
        print(f"  cold rehydration={result['cold_rehydration_s']}s")

    # Sustained write load, one pass per target rate.
    result["write_load"] = []
    for rate in args.write_rates:
        print(f"  write load: {rate} rows/s for {args.load_seconds}s")
        observer = Subscriber(mz, BENCH_CLUSTER, f"TO {SCHEMA}.{name}", snapshot=False)
        observer.start()
        observer.ready.wait(timeout=args.hydration_timeout)
        observer.measuring = True
        mark = b.probe.mark()
        with (
            LagProbe(mz, [name], args.sample_interval) as lag,
            WriteLoad(mz, b.scale, rate, writers=args.writers) as load,
        ):
            time.sleep(args.load_seconds)
        # Let the last writes drain before reading the observer's counters,
        # and do not hand the next measurement a backlog.
        time.sleep(args.settle)
        observer.measuring = False
        observer.stop()
        quiesced = quiesce(mz, [name])
        rows_written = load.rows_written
        entry = {
            "write": load.summary(),
            "lag": lag.summary(),
            "memory": b.probe.summary(mark, b.bench_cluster_id),
            "delivery_latency_ms": summarize(observer.latencies_ms),
            "output_inserts": observer.inserts,
            "output_retracts": observer.retracts,
            "output_rows_per_input_row": (
                round((observer.inserts + observer.retracts) / rows_written, 3)
                if rows_written
                else None
            ),
            "observer_error": observer.failed,
            "quiesce_s": quiesced,
        }
        result["write_load"].append(entry)
        print(
            f"    achieved={entry['write']['achieved_rows_per_second']}/s"
            f" p50={entry['delivery_latency_ms'].get('p50')}ms"
            f" p99={entry['delivery_latency_ms'].get('p99')}ms"
            f" lag_max={entry['lag']['lag_max_ms']}ms"
            f" amplification={entry['output_rows_per_input_row']}"
            f" quiesce={quiesced}s"
        )

    if not args.keep_views:
        mz.execute(f"DROP MATERIALIZED VIEW {SCHEMA}.{name}")
    return result


def measure_subscription_fanout(
    b: Bench,
    form: SubscriptionForm,
    count: int,
    baseline: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Measure one fan-out point of one subscription form.

    `baseline` is the same form's zero-subscriber measurement. Subtracting it
    is what makes per-subscriber cost meaningful: the write load alone moves
    memory and CPU, and charging that to the subscribers would make the first
    one look enormous.
    """
    mz, args = b.mz, b.args
    print(f"--- subscriptions: {form.key} x {count}")
    result: dict[str, Any] = {
        "phase": "subscription",
        "form": form.key,
        "question": form.question,
        "subscribers": count,
    }
    idle = b.probe.latest()
    result["idle_memory_bytes"] = {
        "environmentd": idle.environmentd,
        "cluster": idle.by_cluster.get(b.bench_cluster_id, 0),
    }

    fleet = SubscriberFleet(
        mz,
        BENCH_CLUSTER,
        form,
        b.scale,
        count,
        snapshot=args.subscriber_snapshot,
        ready_timeout=args.subscriber_ready_timeout,
        wave=args.subscriber_wave,
    )
    mark = b.probe.mark()
    start = time.time()
    fleet.start()
    result["startup_wall_s"] = round(time.time() - start, 2)
    result["startup_memory"] = b.probe.summary(mark, b.bench_cluster_id)

    fleet.set_measuring(True)
    mark = b.probe.mark()
    with (
        LagProbe(mz, list(form.requires), args.sample_interval) as lag,
        WriteLoad(
            mz, b.scale, args.subscriber_write_rate, writers=args.writers
        ) as load,
    ):
        time.sleep(args.load_seconds)
    time.sleep(args.settle)
    fleet.set_measuring(False)

    result["write"] = load.summary()
    result["lag"] = lag.summary()
    result["memory"] = b.probe.summary(mark, b.bench_cluster_id)
    result["fleet"] = fleet.summary()
    # Sampled after the load window: the introspection sources behind
    # `mz_dataflows` refresh on an interval, so a count taken the instant a
    # fleet finishes connecting undercounts it.
    result["dataflows"] = dataflow_count(mz)
    # Rows each subscriber received per row written. For `direct` every write
    # reaches every subscriber, so anything under 2.0 means the fleet was
    # still draining when the window closed -- the delivery latencies in that
    # row are then a statement about whoever could not keep up, which at high
    # fan-out is usually this harness.
    rows_written = result["write"]["rows_written"]
    result["rows_per_subscriber_per_write"] = (
        round(result["fleet"]["rows_delivered"] / (count * rows_written), 3)
        if count and rows_written
        else None
    )

    # Charge the fleet only what it added over the same form's
    # zero-subscriber run. Only meaningful once every subscriber is up: a
    # partial fleet's cost is not the fleet's cost.
    per_sub_cluster = None
    per_sub_envd = None
    per_sub_cpu = None
    if count and fleet.ready_count == count and baseline is not None:
        base = baseline["memory"]
        for key, target in (
            ("cluster_peak_bytes", "cluster"),
            ("environmentd_peak_bytes", "envd"),
            ("cluster_cpu_seconds", "cpu"),
        ):
            mine, theirs = result["memory"].get(key), base.get(key)
            if mine is None or theirs is None:
                continue
            per = (mine - theirs) / count
            if target == "cluster":
                per_sub_cluster = round(per)
            elif target == "envd":
                per_sub_envd = round(per)
            else:
                per_sub_cpu = round(per, 4)
    result["cluster_bytes_per_subscriber"] = per_sub_cluster
    result["envd_bytes_per_subscriber"] = per_sub_envd
    result["cluster_cpu_seconds_per_subscriber"] = per_sub_cpu

    fleet.stop()
    time.sleep(args.settle)
    result["quiesce_s"] = quiesce(mz, list(form.requires))
    print(
        f"  ready={result['fleet']['ready']}/{count}"
        f" dataflows={result['dataflows']}"
        f" startup={result['startup_wall_s']}s"
        f" p50={result['fleet']['delivery_latency_ms'].get('p50')}ms"
        f" p99={result['fleet']['delivery_latency_ms'].get('p99')}ms"
        f" cluster_peak={result['memory'].get('cluster_peak_bytes')}B"
        f" per_sub_cluster={per_sub_cluster}B"
        f" per_sub_envd={per_sub_envd}B"
        f" rows/sub/write={result['rows_per_subscriber_per_write']}"
        f" cpu={result['memory'].get('cluster_cpu_utilization')}"
        f" lag_max={result['lag']['lag_max_ms']}ms"
    )
    return result


# ---------------------------------------------------------------------------
# Workflow
# ---------------------------------------------------------------------------


def int_list(raw: str) -> list[int]:
    return [int(x) for x in raw.split(",") if x.strip()]


def str_list(raw: str) -> list[str]:
    return [x.strip() for x in raw.split(",") if x.strip()]


def envd_cpu(memory: dict[str, Any]) -> float | None:
    """environmentd cores used over a measurement window."""
    seconds = memory.get("environmentd_cpu_seconds")
    window = memory.get("window_s")
    if seconds is None or not window:
        return None
    return seconds / window


def workflow_default(c: Composition, parser: WorkflowArgumentParser) -> None:
    parser.add_argument("--issues", type=int, default=1_000_000)
    parser.add_argument("--authors", type=int, default=100_000)
    parser.add_argument("--tags", type=int, default=500)
    parser.add_argument("--tags-per-issue", type=int, default=5)
    parser.add_argument("--workspaces", type=int, default=10_000)
    parser.add_argument("--users", type=int, default=10_000)
    parser.add_argument("--workspaces-per-user", type=int, default=5)
    parser.add_argument("--acl-per-issue", type=int, default=5)
    parser.add_argument("--topk", type=int, default=100)
    parser.add_argument("--chunk", type=int, default=250_000)

    parser.add_argument(
        "--cluster-size", type=str, default="scale=1,workers=4,mem=8GiB"
    )
    parser.add_argument(
        "--writer-cluster-size", type=str, default="scale=1,workers=2,mem=4GiB"
    )

    parser.add_argument(
        "--phases",
        type=str_list,
        default=["view", "subscription"],
        help="Comma-separated: view, subscription.",
    )
    parser.add_argument(
        "--variants",
        type=str_list,
        default=list(VIEW_VARIANTS),
        help=f"Comma-separated subset of {', '.join(VIEW_VARIANTS)}.",
    )
    parser.add_argument(
        "--forms",
        type=str_list,
        default=list(SUBSCRIPTION_FORMS),
        help=f"Comma-separated subset of {', '.join(SUBSCRIPTION_FORMS)}.",
    )
    parser.add_argument("--write-rates", type=int_list, default=[100, 1000])
    parser.add_argument(
        "--subscriber-counts", type=int_list, default=[1, 10, 100, 1000]
    )
    parser.add_argument("--subscriber-write-rate", type=int, default=100)
    parser.add_argument("--subscriber-snapshot", action="store_true")
    parser.add_argument(
        "--serving-indexes",
        action="store_true",
        default=True,
        help="Index the relations subscriber queries join, on the serving"
        " cluster, so their dataflows import one shared arrangement instead of"
        " each building its own.",
    )
    parser.add_argument(
        "--no-serving-indexes", dest="serving_indexes", action="store_false"
    )
    parser.add_argument("--subscriber-ready-timeout", type=float, default=120.0)
    parser.add_argument("--subscriber-wave", type=int, default=50)
    parser.add_argument("--writers", type=int, default=2)
    parser.add_argument("--load-seconds", type=float, default=60.0)
    parser.add_argument("--settle", type=float, default=5.0)
    parser.add_argument("--sample-interval", type=float, default=1.0)
    parser.add_argument("--hydration-timeout", type=float, default=1800.0)
    parser.add_argument("--measure-restart", action="store_true", default=True)
    parser.add_argument(
        "--no-measure-restart", dest="measure_restart", action="store_false"
    )
    parser.add_argument("--keep-views", action="store_true")
    parser.add_argument("--skip-load", action="store_true", help="Reuse the dataset.")
    parser.add_argument(
        "--timestamp-interval",
        type=str,
        default="1s",
        help="Timestamp assignment interval. This is the floor on how fast a"
        " table write can reach a subscriber, so a benchmark of delivery"
        " latency is a benchmark of this setting as much as of the dataflow.",
    )
    parser.add_argument("--record", type=str, default="feed-benchmark-results.json")
    parser.add_argument(
        "--summarize",
        type=str,
        help="Print the markdown summary of an existing results file and exit,"
        " without running anything.",
    )
    args = parser.parse_args()

    if args.summarize:
        with open(args.summarize) as f:
            print_summary(json.load(f))
        return

    scale = Scale(
        issues=args.issues,
        authors=args.authors,
        tags=args.tags,
        tags_per_issue=args.tags_per_issue,
        workspaces=args.workspaces,
        users=args.users,
        workspaces_per_user=args.workspaces_per_user,
        acl_per_issue=args.acl_per_issue,
        topk=args.topk,
    )

    unknown = set(args.variants) - set(VIEW_VARIANTS)
    assert not unknown, f"unknown variants: {sorted(unknown)}"
    unknown = set(args.forms) - set(SUBSCRIPTION_FORMS)
    assert not unknown, f"unknown subscription forms: {sorted(unknown)}"

    c.up("materialized")
    mz = Mz(
        f"postgresql://materialize@localhost:{c.port('materialized', 6875)}/materialize",
        f"postgresql://mz_system@localhost:{c.port('materialized', 6877)}/materialize",
    )

    results: dict[str, Any] = {
        "config": {k: v for k, v in vars(args).items()},
        "scale": vars(scale),
        "environment": {
            "mz_version": mz.scalar("SELECT mz_version()", cluster="quickstart"),
            "cluster_size": args.cluster_size,
            "cpus": os.cpu_count(),
        },
        "records": [],
    }

    def flush() -> None:
        with open(args.record, "w") as f:
            json.dump(results, f, indent=2, default=str)

    if args.timestamp_interval != "1s":
        for param in (
            "min_timestamp_interval",
            "max_timestamp_interval",
            "default_timestamp_interval",
        ):
            mz.execute_system(f"ALTER SYSTEM SET {param} = '{args.timestamp_interval}'")

    print("--- clusters")
    for cluster, size in (
        (BENCH_CLUSTER, args.cluster_size),
        (WRITER_CLUSTER, args.writer_cluster_size),
    ):
        exists = mz.scalar(
            f"SELECT count(*) FROM mz_clusters WHERE name = '{cluster}'",
            cluster="quickstart",
        )
        # The writer cluster owns the index the write path reads through, and
        # that index is built by the loader. Recreating the cluster on a run
        # that reuses the dataset would silently drop it.
        if exists and args.skip_load and cluster == WRITER_CLUSTER:
            print(f"  reusing {cluster}")
            continue
        mz.execute(f"DROP CLUSTER IF EXISTS {cluster} CASCADE", cluster="quickstart")
        mz.execute(f"CREATE CLUSTER {cluster} SIZE '{size}'", cluster="quickstart")

    bench = Bench(
        composition=c,
        mz=mz,
        probe=ProcessProbe(c, interval=args.sample_interval),
        scale=scale,
        args=args,
        bench_cluster_id=str(
            mz.scalar(
                f"SELECT id FROM mz_clusters WHERE name = '{BENCH_CLUSTER}'",
                cluster="quickstart",
            )
        ),
    )
    bench.probe.start()

    if not args.skip_load:
        print("--- dataset")
        load_start = time.time()
        results["dataset"] = {
            "timings_s": load_dataset(mz, scale, args.chunk),
            "total_s": None,
        }
        results["dataset"]["total_s"] = round(time.time() - load_start, 2)
        print(f"  total {results['dataset']['total_s']}s")
        flush()
    else:
        print("--- verifying the existing dataset")
        results["dataset"] = {"reused": verify_dataset(mz, scale)}

    if "view" in args.phases:
        for key in args.variants:
            results["records"].append(measure_view_variant(bench, VIEW_VARIANTS[key]))
            flush()

    if "subscription" in args.phases:
        # The subscription forms read shared feeds; build the ones they need
        # once and leave them up for the whole sweep.
        needed = {v for key in args.forms for v in SUBSCRIPTION_FORMS[key].requires}
        print(f"--- shared views for subscriptions: {sorted(needed)}")
        for key in sorted(needed):
            variant = VIEW_VARIANTS[key]
            exists = mz.scalar(
                f"""SELECT count(*) FROM mz_objects o
                    JOIN mz_schemas s ON s.id = o.schema_id
                    WHERE s.name = '{SCHEMA}' AND o.name = '{key}'""",
                cluster="mz_catalog_server",
            )
            if not exists:
                mz.execute(
                    f"CREATE MATERIALIZED VIEW {SCHEMA}.{key} AS {variant.sql(scale)}",
                    cluster=BENCH_CLUSTER,
                )
            hydrated = wait_hydrated(mz, key, args.hydration_timeout)
            print(f"  {key} hydrated in {hydrated}s")

        if args.serving_indexes:
            print("--- serving indexes")
            results["serving_indexes"] = create_serving_indexes(mz, args)

        for form_key in args.forms:
            form = SUBSCRIPTION_FORMS[form_key]
            # Zero-subscriber run under the same write load: the reference
            # every fan-out point of this form is charged against.
            baseline = measure_subscription_fanout(bench, form, 0)
            results["records"].append(baseline)
            flush()
            for count in args.subscriber_counts:
                record = measure_subscription_fanout(bench, form, count, baseline)
                results["records"].append(record)
                flush()
                # A fleet that could not be established is the ceiling for
                # this form; larger counts would only measure the same wall.
                if record["fleet"]["ready"] < count:
                    limit = (
                        "the harness ran out of threads"
                        if record["fleet"]["harness_limited"]
                        else "Materialize could not establish them"
                    )
                    print(
                        f"  only {record['fleet']['ready']}/{count} subscribers"
                        f" became ready ({limit}); stopping the {form_key} sweep"
                    )
                    break

    bench.probe.stop()
    flush()
    print(f"--- results written to {args.record}")
    print_summary(results)


def mib(value: Any) -> str:
    return "-" if value is None else f"{float(value) / 1024 / 1024:.0f}"


def num(value: Any, digits: int = 0) -> str:
    return "-" if value is None else f"{float(value):.{digits}f}"


def print_summary(results: dict[str, Any]) -> None:
    """Render a recorded run as markdown tables."""
    scale = results["scale"]
    print(
        f"Scale: {scale['issues']} issues, {scale['authors']} authors,"
        f" {scale['tags_per_issue']} tags/issue, {scale['workspaces']} workspaces,"
        f" {scale['users']} users, top-{scale['topk']}."
        f" Cluster: {results['environment']['cluster_size']}."
        f" Version: {results['environment']['mz_version']}."
    )

    views = [r for r in results["records"] if r["phase"] == "view"]
    if views:
        print()
        print(
            "| variant | topk input | hydration s | cold rehydrate s |"
            " peak MiB | idle MiB | arrangement MiB | output rows |"
        )
        print("|---|---|---|---|---|---|---|---|")
        for r in views:
            memory = r.get("hydration_memory", {})
            print(
                f"| `{r['variant']}` | {','.join(r.get('plan_topk_inputs') or ['-'])} |"
                f" {num(r.get('hydration_s'), 1)} |"
                f" {num(r.get('cold_rehydration_s'), 1)} |"
                f" {mib(memory.get('cluster_peak_bytes'))} |"
                f" {mib(memory.get('cluster_final_bytes'))} |"
                f" {mib((r.get('arrangement') or {}).get('size_bytes'))} |"
                f" {r.get('output_rows')} |"
            )

        print()
        print(
            "| variant | target rows/s | achieved rows/s | p50 ms | p99 ms |"
            " out rows/write | lag max ms | lag slope ms/s | cluster CPU |"
        )
        print("|---|---|---|---|---|---|---|---|---|")
        for r in views:
            for entry in r.get("write_load", []):
                latency = entry["delivery_latency_ms"]
                print(
                    f"| `{r['variant']}` | {entry['write']['target_rows_per_second']} |"
                    f" {num(entry['write']['achieved_rows_per_second'], 1)} |"
                    f" {num(latency.get('p50'))} | {num(latency.get('p99'))} |"
                    f" {num(entry.get('output_rows_per_input_row'), 2)} |"
                    f" {num(entry['lag'].get('lag_max_ms'))} |"
                    f" {num(entry['lag'].get('lag_slope_ms_per_s'), 2)} |"
                    f" {num(entry['memory'].get('cluster_cpu_utilization'), 2)} |"
                )

    subs = [r for r in results["records"] if r["phase"] == "subscription"]
    if subs:
        print()
        print(
            "| form | N | ready | dataflows | startup s | p50 ms | p99 ms |"
            " peak MiB | MiB/sub | envd MiB/sub | rows/sub/write | cluster CPU |"
            " envd CPU | lag max ms |"
        )
        print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
        for r in subs:
            fleet = r["fleet"]
            latency = fleet["delivery_latency_ms"]
            print(
                f"| `{r['form']}` | {r['subscribers']} | {fleet['ready']} |"
                f" {r.get('dataflows') if r.get('dataflows') is not None else '-'} |"
                f" {num(r.get('startup_wall_s'), 1)} |"
                f" {num(latency.get('p50'))} | {num(latency.get('p99'))} |"
                f" {mib(r['memory'].get('cluster_peak_bytes'))} |"
                f" {mib(r.get('cluster_bytes_per_subscriber'))} |"
                f" {mib(r.get('envd_bytes_per_subscriber'))} |"
                f" {num(r.get('rows_per_subscriber_per_write'), 2)} |"
                f" {num(r['memory'].get('cluster_cpu_utilization'), 2)} |"
                f" {num(envd_cpu(r['memory']), 2)} |"
                f" {num(r['lag'].get('lag_max_ms'))} |"
            )
