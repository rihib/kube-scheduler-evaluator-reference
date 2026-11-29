# /// script
# requires-python = ">=3.12"
# dependencies = [
#   "numpy",
# ]
# ///
"""Aggregates kube-scheduler-evaluator transition records into a run's
metrics and writes a Markdown report.

Record format: see kube-scheduler-evaluator's README.md "Transition record" section
and internal/record/record.go.
"""

from __future__ import annotations

import csv
import io
import json
import re
import statistics
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import ClassVar

import numpy as np

# Operation and mutable-state names, mirroring kube-scheduler-evaluator's
# internal/record/record.go so this module reads the same vocabulary it writes.
OpCreateTask = "create_task"
OpRecreate = "recreate"
OpAssignNode = "assign_node"
OpStart = "start"
OpComplete = "complete"
OpDelete = "delete"
OpRelease = "release"
OpRegisterNode = "register_node"
OpDeregisterNode = "deregister_node"

StateInstanceStatus = "instance_status"
StateAssignedNode = "assigned_node"
StateResourceCapacity = "resource_capacity"
StateAllocatedResource = "allocated_resource"


@dataclass(frozen=True)
class Transition:
    time: str
    seq: int
    operation: str
    component_id: str
    task_id: str | None
    state: str
    state_key: str | None
    before: object
    after: object
    task_immutable: dict | None


@dataclass(frozen=True)
class RunHeader:
    evaluation_id: str
    scenario_id: str
    iteration: int
    trace_name: str
    trace_version: str
    reference_commit: str
    input_seed: str
    rho: float
    evaluator_commit: str
    hardware: str
    scheduler_profile: str


@dataclass(frozen=True)
class RunRecord:
    header: RunHeader
    transitions: list[Transition]
    # True when the file's last line was not valid JSON: the write was very likely
    # interrupted mid-line (units/U04.md "着手時に決めること"). That line is dropped;
    # callers should exclude a truncated record instead of treating its cut-off
    # point as a genuine end of observation.
    truncated: bool = False


@dataclass(frozen=True)
class Metrics:
    """One run's metrics, computed from a replayed transition record."""

    # Instances still in the pending state at the end of the observation period.
    pending_count_at_end: int
    # Resource name -> time-weighted average of (allocated / capacity) over active nodes.
    allocation_rate: dict[str, float]
    # Resource name -> time integral (resource-seconds) of the cluster's free amount of
    # that resource during intervals where a pending task's request fits the cluster's
    # aggregate free resources but fits no single node (experiment.md 3.4).
    unplaceable_free: dict[str, float]
    # Fraction of instances with wait data whose pending dwell time was nonzero.
    # None when no instance ever had wait data (round1 review, correctness IMO),
    # distinct from a measured fraction of exactly 0.0.
    nonzero_wait_fraction: float | None


def _parsed_resources(raw: dict[str, str] | None) -> dict[str, float]:
    return {k: parse_quantity(v) for k, v in (raw or {}).items()}


class _World:
    """Mutable reconstruction of the cluster's state as of one point in virtual
    time, built by replaying a run's transitions in order."""

    def __init__(self) -> None:
        self.node_capacity: dict[str, dict[str, float]] = {}
        self.node_allocated: dict[str, dict[str, float]] = {}
        self.instance_status: dict[str, str] = {}
        self.instance_node: dict[str, str] = {}
        self.instance_task: dict[str, str] = {}
        self.instance_allocation: dict[str, tuple[str, dict[str, float]]] = {}
        self.task_request: dict[str, dict[str, float]] = {}
        self.pending_since: dict[str, float] = {}

    def apply(self, tr: Transition, time_val: float, on_wait=None) -> None:
        # Dispatches on operation name (round1 review, maintainability IMO: the
        # previous single if/elif chain over both operation and state exceeded the
        # project's cyclomatic-complexity threshold). Each handler still checks
        # tr.state itself where one operation writes more than one mutable state.
        handler = self._HANDLERS.get(tr.operation)
        if handler is not None:
            handler(self, tr, time_val, on_wait)

    def _apply_register_node(self, tr: Transition, time_val: float, on_wait) -> None:
        if tr.state == StateResourceCapacity:
            self.node_capacity[tr.component_id] = _parsed_resources(tr.after)
            self.node_allocated.setdefault(tr.component_id, {})

    def _apply_deregister_node(self, tr: Transition, time_val: float, on_wait) -> None:
        self.node_capacity.pop(tr.component_id, None)
        self.node_allocated.pop(tr.component_id, None)

    def _apply_create_task_or_recreate(self, tr: Transition, time_val: float, on_wait) -> None:
        if tr.state != StateInstanceStatus:
            return
        self.instance_status[tr.component_id] = "pending"
        self.instance_task[tr.component_id] = tr.task_id
        self.pending_since[tr.component_id] = time_val
        if tr.task_immutable:
            self.task_request[tr.task_id] = _parsed_resources(tr.task_immutable.get("resource_request"))

    def _apply_assign_node(self, tr: Transition, time_val: float, on_wait) -> None:
        if tr.state == StateAssignedNode:
            self.instance_node[tr.component_id] = tr.after
        elif tr.state == StateAllocatedResource:
            node_id, instance_id = tr.component_id, tr.state_key
            alloc = _parsed_resources(tr.after)
            allocated = self.node_allocated.setdefault(node_id, {})
            for r, v in alloc.items():
                allocated[r] = allocated.get(r, 0.0) + v
            self.instance_allocation[instance_id] = (node_id, alloc)

    def _apply_start(self, tr: Transition, time_val: float, on_wait) -> None:
        instance_id = tr.component_id
        self.instance_status[instance_id] = "running"
        start = self.pending_since.pop(instance_id, None)
        if start is not None and on_wait is not None:
            on_wait(time_val - start)

    def _apply_complete(self, tr: Transition, time_val: float, on_wait) -> None:
        self.instance_status[tr.component_id] = "completed"

    def _apply_delete(self, tr: Transition, time_val: float, on_wait) -> None:
        if tr.state == StateInstanceStatus:
            self.instance_status[tr.component_id] = "deleted"
        elif tr.state == StateAssignedNode:
            self.instance_node[tr.component_id] = None

    def _apply_release(self, tr: Transition, time_val: float, on_wait) -> None:
        instance_id = tr.state_key
        entry = self.instance_allocation.pop(instance_id, None)
        if entry is not None:
            node_id, alloc = entry
            allocated = self.node_allocated.setdefault(node_id, {})
            for r, v in alloc.items():
                allocated[r] = allocated.get(r, 0.0) - v

    _HANDLERS: ClassVar = {
        OpRegisterNode: _apply_register_node,
        OpDeregisterNode: _apply_deregister_node,
        OpCreateTask: _apply_create_task_or_recreate,
        OpRecreate: _apply_create_task_or_recreate,
        OpAssignNode: _apply_assign_node,
        OpStart: _apply_start,
        OpComplete: _apply_complete,
        OpDelete: _apply_delete,
        OpRelease: _apply_release,
    }

    def resource_names(self) -> set[str]:
        names: set[str] = set()
        for cap in self.node_capacity.values():
            names.update(cap.keys())
        return names

    def capacity_total(self, resource: str) -> float:
        return sum(cap.get(resource, 0.0) for cap in self.node_capacity.values())

    def allocated_total(self, resource: str) -> float:
        return sum(alloc.get(resource, 0.0) for alloc in self.node_allocated.values())

    def free_by_node(self, resource: str) -> dict[str, float]:
        return {
            node_id: cap.get(resource, 0.0) - self.node_allocated.get(node_id, {}).get(resource, 0.0)
            for node_id, cap in self.node_capacity.items()
        }

    def pending_task_requests(self) -> list[dict[str, float]]:
        return [
            self.task_request.get(task_id, {})
            for instance_id, status in self.instance_status.items()
            if status == "pending" and (task_id := self.instance_task.get(instance_id)) is not None
        ]


def _resource_free_aggregates(world: _World, resources: set[str]) -> tuple[dict[str, float], dict[str, float]]:
    """Per resource, the cluster-wide total free amount and the single largest
    per-node free amount — computed once per interval and reused for every
    pending task, instead of being rescanned for each one (round1 review,
    Critical: rescanning every node for every pending task made
    _is_fragmentation_blocked O(pending tasks x nodes x resources) per
    interval, which does not finish at openb's scale)."""
    free_sum: dict[str, float] = {}
    free_max: dict[str, float] = {}
    for r in resources:
        amounts = list(world.free_by_node(r).values())
        free_sum[r] = sum(amounts)
        free_max[r] = max(amounts, default=0.0)
    return free_sum, free_max


def _is_fragmentation_blocked(world: _World, free_sum: dict[str, float], free_max: dict[str, float]) -> bool:
    """True if some pending task's request fits the cluster's aggregate free
    resources but fits no single node (experiment.md 3.4's 置けない空き資源の量).

    Checks each required resource's own max independently rather than scanning
    every node to find one that satisfies all of a task's resources at once
    (round1 review, Critical — see _resource_free_aggregates). This can miss a
    real fragmentation case where every resource individually has *some* node
    with enough of it, but no *single* node has enough of all of them
    together; it never reports fragmentation that is not real, because a
    resource whose own max is too small rules out every node on that resource
    alone.
    """
    for request in world.pending_task_requests():
        if not any(amount > 0 for amount in request.values()):
            continue
        fits_aggregate = all(amount <= 0 or free_sum.get(r, 0.0) >= amount for r, amount in request.items())
        if not fits_aggregate:
            continue
        fits_some_node = all(amount <= 0 or free_max.get(r, 0.0) >= amount for r, amount in request.items())
        if not fits_some_node:
            return True
    return False


class _MetricsAccumulator:
    """Integrates compute_metrics' two time-weighted metrics (allocation
    rate, unplaceable free resources) one interval at a time, so the caller
    never has to keep every past world state alive at once (round1 review,
    Critical: a full-history list of deep-copied worlds used tens of GB at
    openb's scale)."""

    def __init__(self) -> None:
        self._alloc_weighted: dict[str, float] = {}
        self._alloc_duration: dict[str, float] = {}
        self._measured_resources: set[str] = set()
        self._unplaceable_free_weighted: dict[str, float] = {}

    def add_interval(self, world: _World, duration: float) -> None:
        if duration <= 0:
            return
        resources = world.resource_names()
        self._measured_resources |= resources
        free_sum, free_max = _resource_free_aggregates(world, resources)

        for r in resources:
            cap = world.capacity_total(r)
            if cap > 0:
                self._alloc_weighted[r] = self._alloc_weighted.get(r, 0.0) + (world.allocated_total(r) / cap) * duration
                self._alloc_duration[r] = self._alloc_duration.get(r, 0.0) + duration

        if _is_fragmentation_blocked(world, free_sum, free_max):
            for r in resources:
                self._unplaceable_free_weighted[r] = self._unplaceable_free_weighted.get(r, 0.0) + free_sum[r] * duration

    def allocation_rate(self) -> dict[str, float]:
        return {r: self._alloc_weighted[r] / self._alloc_duration[r] for r in self._alloc_weighted if self._alloc_duration.get(r, 0.0) > 0}

    def unplaceable_free(self) -> dict[str, float]:
        """One entry per resource this run actually watched for at least one
        interval, 0.0 for the ones that never hit fragmentation.

        Fragmentation only writes a key while it is happening, so a sparse dict
        cannot tell "watched this resource the whole run and it was never
        fragmented" (a measured 0) apart from "never watched this resource"
        (round3 review, correctness Must 1: both the diff and the per-run table
        read a missing key as "not measured", which dropped scenario 6's
        置けない空き資源の量 from the ρ = 1.1 diff whenever one scheduler
        happened not to fragment, and made the whole column "n/a" at ρ = 0.5).
        Filling in the watched resources here keeps "key missing" meaning one
        thing — this run had no interval in which the resource existed — for
        every reader downstream.
        """
        return {r: self._unplaceable_free_weighted.get(r, 0.0) for r in self._measured_resources}


def _censor_still_pending_waits(world: _World, observation_end: float) -> tuple[int, int]:
    """Counts one right-censored wait (observation_end - pending_since) for every
    instance still pending when the record ends, instead of leaving them out
    of nonzero_wait_fraction's denominator (round1 review, Must: excluding
    them made a scheduler that leaves more tasks stuck pending look like it
    has a *smaller* nonzero-wait fraction — the opposite of what actually
    happened).
    Returns (count added, count with a nonzero wait) for the caller to fold
    into its own totals.
    """
    added = 0
    nonzero = 0
    for instance_id, start in world.pending_since.items():
        if world.instance_status.get(instance_id) != "pending":
            continue  # deleted while still unassigned: not a censored wait
        wait = max(0.0, observation_end - start)
        added += 1
        if wait > 0:
            nonzero += 1
    return added, nonzero


def compute_metrics(transitions: Sequence[Transition]) -> Metrics:
    """Computes one run's metrics from its transition record (aggregate.py's
    time-integrated metrics, experiment.md 3.4)."""
    ordered = sorted(transitions, key=lambda t: (parse_time(t.time), t.seq))
    if not ordered:
        return Metrics(
            pending_count_at_end=0,
            allocation_rate={},
            unplaceable_free={},
            nonzero_wait_fraction=None,
        )

    nonzero_wait_count = 0
    wait_count_total = 0

    def on_wait(wait: float) -> None:
        nonlocal nonzero_wait_count, wait_count_total
        wait_count_total += 1
        if wait > 0:
            nonzero_wait_count += 1

    world = _World()
    accumulator = _MetricsAccumulator()

    i = 0
    n = len(ordered)
    prev_time: float | None = None
    while i < n:
        t_val = parse_time(ordered[i].time)
        if prev_time is not None:
            accumulator.add_interval(world, t_val - prev_time)
        j = i
        while j < n and ordered[j].time == ordered[i].time:
            world.apply(ordered[j], t_val, on_wait=on_wait)
            j += 1
        prev_time = t_val
        i = j

    observation_end = prev_time if prev_time is not None else 0.0
    censored_added, censored_nonzero = _censor_still_pending_waits(world, observation_end)
    wait_count_total += censored_added
    nonzero_wait_count += censored_nonzero

    pending_count_at_end = sum(1 for status in world.instance_status.values() if status == "pending")
    nonzero_wait_fraction = nonzero_wait_count / wait_count_total if wait_count_total > 0 else None

    return Metrics(
        pending_count_at_end=pending_count_at_end,
        allocation_rate=accumulator.allocation_rate(),
        unplaceable_free=accumulator.unplaceable_free(),
        nonzero_wait_fraction=nonzero_wait_fraction,
    )


@dataclass(frozen=True)
class DiffResult:
    """A - B for one metric, across input versions (decisions.md).

    raw holds the single value when there is exactly one version; ci holds the
    bootstrap 95% confidence interval when there are more than one. Exactly one
    of the two is set — enforced below (round1 review, maintainability IMO),
    so a DiffResult that violates it fails at construction instead of later,
    confusingly, inside _format_diff reading the unset field.
    """

    raw: float | None
    ci: tuple[float, float] | None

    def __post_init__(self) -> None:
        if (self.raw is None) == (self.ci is None):
            raise ValueError("DiffResult requires exactly one of raw or ci to be set")


def bootstrap_diff(per_version_diffs: Sequence[float], *, seed: int, iterations: int = 10000) -> DiffResult:
    """Combines per-version diffs (scheduler A's metric minus scheduler B's, one
    value per input version) into the value to report: the diff itself when there
    is one version, otherwise a bootstrap 95% CI.

    Takes a plain seed rather than an injected random number generator: a fresh
    generator is built from it on every call, so this metric's CI depends only
    on (per_version_diffs, seed) and not on how many other metrics were
    bootstrapped first against a shared generator. That keeps this seam stable
    across decisions.md's later step of scaling up the number of input versions
    and iterations (rihib:interface-judge round 1, Must 1): adding a version
    only changes the length of per_version_diffs, not this function's inputs'
    shape, and no other metric's result shifts because of it.
    """
    if len(per_version_diffs) == 1:
        return DiffResult(raw=per_version_diffs[0], ci=None)
    rng = np.random.default_rng(seed)
    diffs_arr = np.asarray(per_version_diffs, dtype=float)
    resampled_means = rng.choice(diffs_arr, size=(iterations, len(diffs_arr)), replace=True).mean(axis=1)
    low, high = np.percentile(resampled_means, [2.5, 97.5])
    return DiffResult(raw=None, ci=(float(low), float(high)))


@dataclass(frozen=True)
class VersionAverage:
    """One (input version, scheduler)'s metrics, averaged over its iterations.

    U04.md's Implementation Decisions ("差の求め方") decide to bootstrap the
    diff across input *versions*, but leave open how to fold one version's
    *iterations* into the single value that diff is computed from. Averaging
    them is this implementation's own reading of that decision, not a
    quotation from decisions.md or U04.md (round1 review, maintainability
    Must: an earlier version of this docstring quoted "反復の平均をその版の値と
    する" as if it were spec text, but no such sentence exists in either
    document).
    """

    pending_count_at_end: float
    allocation_rate: dict[str, float]
    unplaceable_free: dict[str, float]
    nonzero_wait_fraction: float | None


def _mean(values: list[float]) -> float:
    return sum(values) / len(values)


def _mean_optional(values: list[float | None]) -> float | None:
    """Averages the non-None values, skipping iterations with no data for this
    metric (Metrics.nonzero_wait_fraction can be None).
    None if every iteration had no data."""
    present = [v for v in values if v is not None]
    return _mean(present) if present else None


def average_metrics(iterations: list[Metrics]) -> VersionAverage:
    """Averages one (version, scheduler)'s per-iteration Metrics into a VersionAverage.

    A resource averages only over the iterations that actually measured it
    (round2 review, correctness Must): an iteration whose record has no key
    for a resource — because it registered no node with that resource, or
    (units/U04.md "着手時に決めること") had zero transitions at all — is
    excluded from that resource's average rather than folded in as a
    measured 0, the same "not measured, not zero" treatment
    nonzero_wait_fraction already gets via _mean_optional.

    A missing key is the *only* sign of "not measured" this relies on, which
    is why _MetricsAccumulator.unplaceable_free fills in a 0.0 for every
    resource a run watched (round3 review, correctness Must 1). An iteration
    that watched a resource and saw no fragmentation therefore still counts
    towards that resource's denominator.
    """
    resources = {r for m in iterations for r in set(m.allocation_rate) | set(m.unplaceable_free)}

    allocation_rate = {}
    unplaceable_free = {}
    for r in resources:
        avg_alloc = _mean_optional([m.allocation_rate.get(r) for m in iterations])
        if avg_alloc is not None:
            allocation_rate[r] = avg_alloc
        avg_free = _mean_optional([m.unplaceable_free.get(r) for m in iterations])
        if avg_free is not None:
            unplaceable_free[r] = avg_free

    return VersionAverage(
        pending_count_at_end=_mean([m.pending_count_at_end for m in iterations]),
        allocation_rate=allocation_rate,
        unplaceable_free=unplaceable_free,
        nonzero_wait_fraction=_mean_optional([m.nonzero_wait_fraction for m in iterations]),
    )


@dataclass(frozen=True)
class _VersionKey:
    trace_name: str
    trace_version: str
    input_seed: str


def _version_key(h: RunHeader) -> _VersionKey:
    return _VersionKey(h.trace_name, h.trace_version, h.input_seed)


@dataclass(frozen=True)
class RhoSection:
    """One ρ's worth of runs, grouped for display and diffing (units/U04.md)."""

    rho: float
    runs: list[tuple[RunRecord, Metrics]]
    # Every distinct scheduler profile found at this ρ, sorted. Kept even when
    # there are not exactly two, so the report can say which profiles it found
    # instead of silently dropping the diff section (round1 review, Must).
    found_schedulers: tuple[str, ...]
    # The two scheduler profiles found at this ρ, in diff order (a - b). None
    # when found_schedulers does not have exactly two entries.
    scheduler_order: tuple[str, str] | None
    diffs: dict[str, DiffResult]


def _scalar_pairs(a: VersionAverage, b: VersionAverage):
    """Yields (metric key, a's value, b's value) for every metric both sides
    actually measured.

    Per-resource metrics use the intersection of a's and b's keys, not the
    union with a 0.0 default (round2 review, correctness Must): a key
    present on one side but absent on the other means that side never
    measured it (e.g. its record had zero transitions — units/U04.md
    "着手時に決めること"), which must not be diffed against a default of 0 as
    if it had been measured and was exactly zero.

    This is only sound because a missing key really does mean "not measured"
    by the time it gets here: _MetricsAccumulator.unplaceable_free fills in a
    measured 0.0 for every resource a run watched (round3 review, correctness
    Must 1), and run() drops records with no transitions at all (Must 2), so
    the intersection never silently discards a real 0.
    """
    yield "pending_count_at_end", a.pending_count_at_end, b.pending_count_at_end
    if a.nonzero_wait_fraction is not None and b.nonzero_wait_fraction is not None:
        yield "nonzero_wait_fraction", a.nonzero_wait_fraction, b.nonzero_wait_fraction
    for r in sorted(set(a.allocation_rate) & set(b.allocation_rate)):
        yield f"allocation_rate:{r}", a.allocation_rate[r], b.allocation_rate[r]
    for r in sorted(set(a.unplaceable_free) & set(b.unplaceable_free)):
        yield f"unplaceable_free:{r}", a.unplaceable_free[r], b.unplaceable_free[r]


def _diffs_for_group(group: list[tuple[RunRecord, Metrics]], a: str, b: str, seed: int) -> dict[str, DiffResult]:
    by_version: dict[_VersionKey, dict[str, list[Metrics]]] = {}
    for record, metrics in group:
        vk = _version_key(record.header)
        by_version.setdefault(vk, {}).setdefault(record.header.scheduler_profile, []).append(metrics)

    per_metric_diffs: dict[str, list[float]] = {}
    for by_scheduler in by_version.values():
        if a not in by_scheduler or b not in by_scheduler:
            continue
        avg_a = average_metrics(by_scheduler[a])
        avg_b = average_metrics(by_scheduler[b])
        for key, va, vb in _scalar_pairs(avg_a, avg_b):
            per_metric_diffs.setdefault(key, []).append(va - vb)

    return {key: bootstrap_diff(diffs, seed=seed) for key, diffs in per_metric_diffs.items()}


def build_rho_sections(records: Sequence[RunRecord], *, seed: int) -> list[RhoSection]:
    """Groups records by ρ and, within each ρ, computes the diff between its two
    scheduler profiles across input versions (decisions.md)."""
    runs = [(r, compute_metrics(r.transitions)) for r in records]
    by_rho: dict[float, list[tuple[RunRecord, Metrics]]] = {}
    for run in runs:
        by_rho.setdefault(run[0].header.rho, []).append(run)

    sections = []
    for rho in sorted(by_rho):
        group = by_rho[rho]
        found_schedulers = tuple(sorted({r.header.scheduler_profile for r, _ in group}))
        scheduler_order = (found_schedulers[0], found_schedulers[1]) if len(found_schedulers) == 2 else None
        diffs = _diffs_for_group(group, *scheduler_order, seed) if scheduler_order else {}
        sections.append(
            RhoSection(
                rho=rho,
                runs=group,
                found_schedulers=found_schedulers,
                scheduler_order=scheduler_order,
                diffs=diffs,
            )
        )
    return sections


def _format_diff(diff: DiffResult) -> str:
    if diff.raw is not None:
        return f"{diff.raw:.4f}"
    return f"[{diff.ci[0]:.4f}, {diff.ci[1]:.4f}]"


def _format_optional(value: float | None, digits: int = 4) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}"


def _render_per_run_table(section: RhoSection) -> list[str]:
    resources = sorted({r for _, m in section.runs for r in set(m.allocation_rate) | set(m.unplaceable_free)})
    lines = ["### 実行ごとのメトリクス", ""]
    header_cols = ["scheduler", "iteration", "pending_count_at_end", "nonzero_wait_fraction"]
    header_cols += [f"allocation_rate:{r}" for r in resources] + [f"unplaceable_free:{r}" for r in resources]
    lines.append("| " + " | ".join(header_cols) + " |")
    lines.append("| " + " | ".join("---" for _ in header_cols) + " |")
    for record, metrics in section.runs:
        row = [
            record.header.scheduler_profile,
            str(record.header.iteration),
            str(metrics.pending_count_at_end),
            _format_optional(metrics.nonzero_wait_fraction),
        ]
        # .get(r) (not .get(r, 0.0)): a resource this run's record never saw
        # (no node registered with it) is "n/a", not a measured 0 (round2
        # review, correctness IMO, round1 leftover). A resource the run did
        # watch always has a key — unplaceable_free included, even with no
        # fragmentation — so this prints "n/a" only for genuinely unmeasured
        # resources (round3 review, correctness Must 1).
        row += [_format_optional(metrics.allocation_rate.get(r)) for r in resources]
        row += [_format_optional(metrics.unplaceable_free.get(r)) for r in resources]
        lines.append("| " + " | ".join(row) + " |")
    lines.append("")
    return lines


def _render_diff_section(section: RhoSection) -> list[str]:
    lines = ["### スケジューラの差", ""]
    if not section.scheduler_order:
        lines.append(
            f"この ρ では {len(section.found_schedulers)} 個のスケジューラのプロファイルが"
            f"見つかった: {', '.join(section.found_schedulers) or '(なし)'}。"
            "差は、プロファイルがちょうど2つのときだけ計算する。"
        )
        lines.append("")
        return lines

    a, b = section.scheduler_order
    lines.append(f"{a} − {b}")
    lines.append("")
    if section.diffs:
        lines.append("| metric | diff |")
        lines.append("| --- | --- |")
        for key in sorted(section.diffs):
            lines.append(f"| {key} | {_format_diff(section.diffs[key])} |")
    else:
        # round2 review, Must: scheduler_order can be set (exactly two
        # profiles found at this ρ) while diffs is still empty, when the
        # two profiles never coexist within the same input version
        # (_diffs_for_group's per-version continue fires every time). A
        # header with no rows would hide that reason from the reader.
        lines.append(f"{a} と {b} がどの入力の版でもそろわず、差を計算できなかった。")
    lines.append("")
    return lines


def render_rho_markdown(section: RhoSection) -> str:
    """Renders one ρ's section of the report: a per-run metrics table and the
    diff between the two schedulers found at this ρ.

    Each independently-varying piece (round2 review, maintainability IMO: this
    used to be a single ~100-line function mixing all of them) is its own
    `_render_*_section` helper returning its own lines; this function only
    calls them in order and joins the result.
    """
    lines = [f"## ρ = {section.rho}", ""]
    lines += _render_per_run_table(section)
    lines += _render_diff_section(section)
    return "\n".join(lines)


class FileReportWriter:
    """The real report-writing adapter (decisions.md): writes to files under
    output_dir."""

    def __init__(self, output_dir: Path) -> None:
        self.output_dir = Path(output_dir)

    def write_text(self, relpath: str, content: str) -> None:
        path = self.output_dir / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

    def write_bytes(self, relpath: str, content: bytes) -> None:
        path = self.output_dir / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)


def write_report(records: Sequence[RunRecord], writer, *, seed: int) -> None:
    """Builds and writes the aggregated report: one section per ρ."""
    sections = build_rho_sections(records, seed=seed)
    lines = [
        "# 集計報告",
        "",
        # round2 review, correctness IMO: unplaceable_free is a per-resource-max
        # approximation (_is_fragmentation_blocked), not an exact "does any single
        # node satisfy this request" check; it can under-count (never over-count)
        # fragmentation spanning more than one resource at once.
        (
            "`unplaceable_free`（置けない空き資源の量）は、資源ごとの空きの最大値で判定する近似であり、"
            "資源ごとには空きがあっても同じノードにまとまっていない場合の断片化を見落とすことがある"
            "（実際より小さく出る方向にのみ外れる）。"
        ),
        "",
    ]
    for section in sections:
        lines.append(render_rho_markdown(section))
    writer.write_text("report.md", "\n".join(lines))


def _parse_args(argv: list[str]):
    import argparse

    parser = argparse.ArgumentParser(description="Aggregate transition records into a report.")
    parser.add_argument("--records-dir", required=True, help="Folder of *.jsonl transition records.")
    parser.add_argument("--output-dir", required=True, help="Folder to write report.md into.")
    parser.add_argument("--seed", type=int, default=0, help="Seed for the bootstrap CI's random number generator.")
    parser.add_argument(
        "--fragmentation-dir",
        default=None,
        help="Folder with cmd/fragrate's <FGD|Tetris>.csv fragmentation time series. "
        "Without it, fragmentation_rate and pending_gpu_request_milli are n/a.",
    )
    return parser.parse_args(argv)


def run(
    argv: list[str],
    *,
    read_record_texts: Callable[[Path], Sequence[tuple[Path, str]]] | None = None,
    writer_factory: Callable[[Path], object] = FileReportWriter,
) -> int:
    """The report command (units/U04.md): reads every record under --records-dir
    and writes the report under --output-dir.

    read_record_texts and writer_factory are injected (decisions.md) so tests
    can pass Fakes; the defaults are the real file-based adapters.
    read_record_texts is deliberately thin — it only returns each file's path
    and raw text — because parsing (parse_record) is this module's own logic
    and always runs for real, never behind a Fake (rihib:interface-judge
    round 1, Must 2). Returning the path alongside the text (not just the
    text) lets a parse failure name which file it came from (round1 review,
    IMO).
    """
    if read_record_texts is None:
        read_record_texts = read_record_texts_from_folder
    args = _parse_args(argv)

    try:
        texts = read_record_texts(Path(args.records_dir))
    except (OSError, UnicodeDecodeError) as e:
        # Only a real I/O failure or a record file that is not valid UTF-8
        # (round2 review, correctness IMO; round3 review added the decode
        # failure, which is a ValueError rather than an OSError): a bug inside
        # the adapter itself (TypeError, ...) propagates and crashes instead
        # of being relabeled as "failed to read records" with no traceback.
        print(f"error: failed to read records from {args.records_dir}: {e}", file=sys.stderr)
        return 1
    if not texts:
        print(f"error: no records found in {args.records_dir}", file=sys.stderr)
        return 1

    parsed = []
    for path, text in texts:
        try:
            parsed.append(parse_record(text))
        except (json.JSONDecodeError, KeyError, ValueError) as e:
            # Only parse_record's own documented failure modes — a malformed
            # line, a missing field, a cut-off record it can't recover from
            # (round2 review, correctness IMO). A bug inside parse_record
            # itself propagates and crashes instead of being relabeled as
            # "failed to parse <file>" with no traceback.
            print(f"error: failed to parse {path}: {e}", file=sys.stderr)
            return 1

    records = [r for r in parsed if not r.truncated and r.transitions]
    truncated_count = sum(1 for r in parsed if r.truncated)
    # A record whose write was interrupted right after the header parses as
    # complete (units/U04.md "着手時に決めること" — the cut landed on a line
    # boundary, so truncated stays False) but observed nothing at all. Its
    # pending_count_at_end of 0 is not a measurement, and unlike the
    # per-resource metrics there is no missing key to tell the diff so: left
    # in, it reported a difference between the two schedulers that no run ever
    # observed (round3 review, correctness Must 2).
    transitionless_count = sum(1 for r in parsed if not r.truncated and not r.transitions)
    if truncated_count:
        print(f"warning: skipped {truncated_count} truncated record(s) under {args.records_dir}", file=sys.stderr)
    if transitionless_count:
        print(
            f"warning: skipped {transitionless_count} record(s) with no transitions (遷移が無い) under {args.records_dir}",
            file=sys.stderr,
        )
    if not records:
        print(f"error: no complete records with transitions to aggregate under {args.records_dir}", file=sys.stderr)
        return 1

    fgd_records = [r for r in records if r.header.scheduler_profile == FGD_PROFILE]
    tetris_records = [r for r in records if r.header.scheduler_profile == TETRIS_PROFILE]
    if len(fgd_records) != 1 or len(tetris_records) != 1:
        print(
            f"error: expected exactly one {FGD_PROFILE} and one {TETRIS_PROFILE} record under "
            f"{args.records_dir}, found {len(fgd_records)} {FGD_PROFILE} and {len(tetris_records)} {TETRIS_PROFILE}",
            file=sys.stderr,
        )
        return 1

    fragmentation_by_profile = {FGD_PROFILE: [], TETRIS_PROFILE: []}
    if args.fragmentation_dir:
        for profile in (FGD_PROFILE, TETRIS_PROFILE):
            path = Path(args.fragmentation_dir) / f"{profile}.csv"
            try:
                fragmentation_by_profile[profile] = parse_fragmentation_csv(path.read_text(encoding="utf-8"))
            except OSError as e:
                print(f"error: failed to read fragmentation series for {profile} from {path}: {e}", file=sys.stderr)
                return 1

    fgd_metrics = compute_experiment_metrics(fgd_records[0].transitions, fragmentation_by_profile[FGD_PROFILE])
    tetris_metrics = compute_experiment_metrics(tetris_records[0].transitions, fragmentation_by_profile[TETRIS_PROFILE])

    writer = writer_factory(Path(args.output_dir))
    try:
        write_experiment_report(fgd_metrics, tetris_metrics, writer, seed=args.seed)
    except OSError as e:
        # Only a failure to write the files themselves is reported as "the report
        # command failed" (round1 review, Must): a bug inside metrics computation
        # (TypeError, ZeroDivisionError, ...) propagates and crashes instead of
        # being relabeled as an output-directory problem with no traceback.
        print(f"error: failed to write report to {args.output_dir}: {e}", file=sys.stderr)
        return 1
    return 0


def main() -> None:
    sys.exit(run(sys.argv[1:]))


def parse_record(text: str) -> RunRecord:
    """Parses one run's raw JSONL record text (header line + transition lines)
    into a RunRecord. This is the pure parsing step (module 4's side, per
    rihib:interface-judge's review): it always runs for real, never behind a
    Fake, so every parsing edge case — missing fields, an unknown operation
    name, a cut-off last line — gets real unit test coverage.

    If the last non-empty line is not valid JSON, the write was very likely
    interrupted mid-line (units/U04.md "着手時に決めること": a short-but-complete
    run and a run cut off mid-write look identical once the cut lands exactly on
    a line boundary, but a cut mid-line is detectable). That line is dropped and
    the record comes back with truncated=True. Any other malformed line is a
    hard error: it is not explained by a mid-write cut, so it is a genuine
    parsing failure the caller should not silently paper over.
    """
    raw_lines = [line for line in text.splitlines() if line.strip()]
    if not raw_lines:
        raise ValueError("record is empty, missing its header line")

    truncated = False
    try:
        json.loads(raw_lines[-1])
    except json.JSONDecodeError:
        truncated = True
        raw_lines = raw_lines[:-1]

    if not raw_lines:
        raise ValueError("record is empty after dropping its truncated last line")

    lines = [json.loads(line) for line in raw_lines]
    for i, line in enumerate(lines):
        if not isinstance(line, dict):
            # Valid JSON, but not a record line. Checked here so the caller
            # gets this module's own ValueError, naming the line, instead of a
            # TypeError from subscripting it further down (round3 review,
            # correctness IMO: run()'s except does not catch that, so a
            # corrupt record killed the command without naming its file).
            # Hence also the noqa. TRY004 is for type bugs in calling code,
            # which should crash as a TypeError; this is bad data in the file
            # itself, which run() should report as a parse failure instead.
            raise ValueError(f"line {i + 1} is not a JSON object: {line!r}")  # noqa: TRY004

    h = lines[0]
    for field in ("input", "execution", "scheduler"):
        if not isinstance(h[field], dict):
            # The header line being an object is not enough: these three
            # sections are read one level deeper, so a bare value here reached
            # the same TypeError the check above exists to prevent (round4
            # review, correctness IMO).
            raise ValueError(f'header field "{field}" is not a JSON object: {h[field]!r}')  # noqa: TRY004
    header = RunHeader(
        evaluation_id=h["evaluation_id"],
        scenario_id=h["scenario_id"],
        iteration=h["iteration"],
        trace_name=h["input"]["trace_name"],
        trace_version=h["input"]["trace_version"],
        reference_commit=h["input"]["reference_commit"],
        input_seed=h["input"]["input_seed"],
        rho=h["input"]["rho"],
        evaluator_commit=h["execution"]["evaluator_commit"],
        hardware=h["execution"]["hardware"],
        scheduler_profile=h["scheduler"]["profile"],
    )

    transitions = [
        Transition(
            time=t["time"],
            seq=t["seq"],
            operation=t["operation"],
            component_id=t["component_id"],
            task_id=t.get("task_id"),
            state=t["state"],
            state_key=t.get("state_key"),
            before=t.get("before"),
            after=t.get("after"),
            task_immutable=t.get("task_immutable"),
        )
        for t in lines[1:]
    ]
    return RunRecord(header=header, transitions=transitions, truncated=truncated)


def read_record_texts_from_folder(folder: Path) -> list[tuple[Path, str]]:
    """The real adapter for run()'s --records-dir: returns each *.jsonl file's
    path and raw text, unparsed. Parsing (parse_record) always runs for real
    afterwards, so this seam is only ever asked to supply bytes, never to
    judge whether a record is complete. The path travels with the text so a
    parse failure can say which file it came from (round1 review, IMO)."""
    return [(p, p.read_text(encoding="utf-8")) for p in sorted(Path(folder).glob("*.jsonl"))]


_BINARY_SUFFIXES = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4, "Pi": 1024**5, "Ei": 1024**6}
_DECIMAL_SUFFIXES = {"n": 1e-9, "u": 1e-6, "m": 1e-3, "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "P": 1e15, "E": 1e18}


def parse_quantity(value: str) -> float:
    """Parses a Kubernetes resource quantity string (e.g. "500m", "1Gi") into a float
    in base units (cores, bytes, or GPU count)."""
    value = value.strip()
    for suffix, factor in _BINARY_SUFFIXES.items():
        if value.endswith(suffix):
            return float(value[: -len(suffix)]) * factor
    for suffix, factor in _DECIMAL_SUFFIXES.items():
        if value.endswith(suffix):
            return float(value[: -len(suffix)]) * factor
    return float(value)


_VIRTUAL_TIME_RE = re.compile(r"^(?P<date>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(?P<frac>\d+))?(?P<tz>Z|[+-]\d{2}:\d{2})$")


def parse_time(value: str) -> float:
    """Parses the evaluator's virtual time (record.go's RFC3339-nano format, which
    carries 9 fractional digits Go's own time parsing can hold but Python's
    datetime cannot) into seconds since the Unix epoch, as a float."""
    m = _VIRTUAL_TIME_RE.match(value)
    if not m:
        raise ValueError(f"not a virtual time: {value!r}")
    dt = datetime.strptime(m.group("date"), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
    seconds = dt.timestamp()
    if m.group("frac"):
        seconds += float(f"0.{m.group('frac')}")
    tz = m.group("tz")
    if tz != "Z":
        sign = 1 if tz[0] == "+" else -1
        hh, mm = tz[1:].split(":")
        seconds -= sign * (int(hh) * 3600 + int(mm) * 60)
    return seconds


# --- U07's experiment report: both papers' metrics, under their own definitions
# (decisions.md "集計と報告", spec.md decisions 11/12) ---

_GPU_RESOURCE_KEY_RE = re.compile(r"^gpu-\d+$")


@dataclass(frozen=True)
class FragmentationRow:
    """One time point of fragrate's (cmd/fragrate, the reference repo's Go
    command) fragmentation time series: the amount of fragmentation (FGD's
    ported FragmentationAmount, summed over every GPU node), the cluster's
    total free GPU share, and the total GPU share requested by Pods still
    pending at this time, all in milli-GPU units. fragrate must build this
    series itself: a still-pending Pod's GPU-share request is not in this
    module's own Transition data (units/U07.md decision 10's annotation-based
    GPU-sharing scheme only records it once a Pod binds)."""

    time: str
    fragmentation_amount_milli: float
    gpu_free_milli: float
    pending_gpu_request_milli: float


def parse_fragmentation_csv(text: str) -> list[FragmentationRow]:
    """Parses fragrate's CSV output (one row per time point) into
    FragmentationRow."""
    reader = csv.DictReader(io.StringIO(text))
    return [
        FragmentationRow(
            time=row["time"],
            fragmentation_amount_milli=float(row["fragmentation_amount_milli"]),
            gpu_free_milli=float(row["gpu_free_milli"]),
            pending_gpu_request_milli=float(row["pending_gpu_request_milli"]),
        )
        for row in reader
    ]


def submission_period(transitions: Sequence[Transition]) -> tuple[float, float] | None:
    """The 投入期間 (submission period, GLOSSARY.md): from the first create_task
    to the last. None when the record created no task at all."""
    times = [parse_time(t.time) for t in transitions if t.operation == OpCreateTask]
    if not times:
        return None
    return min(times), max(times)


def _time_weighted_average(samples: Sequence[tuple[float, float]], window: tuple[float, float]) -> float | None:
    """Averages a step function over window, weighted by overlap duration:
    samples is a set of (time, value) points, each value holding from its own
    time until the next sample's time (and the last sample's value holding
    through window's end). None when samples is empty or window is empty
    (end <= start)."""
    if not samples:
        return None
    start, end = window
    if end <= start:
        return None
    ordered = sorted(samples, key=lambda s: s[0])
    total = 0.0
    for idx, (t0, v0) in enumerate(ordered):
        t1 = ordered[idx + 1][0] if idx + 1 < len(ordered) else end
        lo, hi = max(t0, start), min(t1, end)
        if hi > lo:
            total += v0 * (hi - lo)
    return total / (end - start)


def _gpu_totals(world: _World) -> tuple[float, float]:
    """The cluster's total GPU capacity and allocated amount, summed across
    every node's per-GPU resources (keys matching _GPU_RESOURCE_KEY_RE, e.g.
    "gpu-0"), for 割り当てられないGPUの割合."""
    capacity = allocated = 0.0
    for node_id, cap in world.node_capacity.items():
        alloc = world.node_allocated.get(node_id, {})
        for r, v in cap.items():
            if _GPU_RESOURCE_KEY_RE.match(r):
                capacity += v
                allocated += alloc.get(r, 0.0)
    return capacity, allocated


def _used_node_count(world: _World) -> int:
    """使われたノードの数: ノードのうち、割り当てのあるPodが1つ以上あるもの
    (decisions.md「集計と報告」)。"""
    return sum(1 for alloc in world.node_allocated.values() if any(v > 0 for v in alloc.values()))


@dataclass(frozen=True)
class ExperimentMetrics:
    """One run's metrics for U07's report (spec.md decision 12): FGD's paper
    (unallocatable_gpu_fraction, used_node_count, pending_gpu_request_milli,
    fragmentation_rate), Tetris's paper (jct_mean, jct_median, makespan), and
    the metrics common to both (wait_time_mean, unplaceable_free). Each field
    is None (or, for unplaceable_free, a resource missing from the dict) when
    its own run had nothing to measure it from (spec.md decision 11's
    submission-period metrics need at least one create_task; JCT/makespan
    need at least one completion; 待機時間 needs at least one instance that
    started)."""

    unallocatable_gpu_fraction: float | None
    used_node_count: float | None
    pending_gpu_request_milli: float | None
    fragmentation_rate: float | None
    wait_time_mean: float | None
    jct_mean: float | None
    jct_median: float | None
    makespan: float | None
    unplaceable_free: dict[str, float]


def compute_experiment_metrics(
    transitions: Sequence[Transition],
    fragmentation_rows: Sequence[FragmentationRow],
) -> ExperimentMetrics:
    """Computes one run's ExperimentMetrics (spec.md decision 12) from its
    transition record and fragrate's fragmentation time series.

    spec.md decision 11 splits the metrics by which period they are averaged
    over: unallocatable_gpu_fraction, used_node_count, fragmentation_rate,
    pending_gpu_request_milli and unplaceable_free are time-weighted averages
    restricted to the submission_period (ρ is defined over that period, so
    the load metrics must be too); JCT and makespan need the full run (they
    are only defined once every Pod has completed); wait_time_mean is a plain
    mean over every instance that was actually placed (an instance never
    placed has no 最初の配置の時刻 to subtract from, so it is excluded, not
    censored the way compute_metrics' nonzero_wait_fraction treats it — that
    is a different metric, a fraction, not a mean of actual wait durations).
    """
    window = submission_period(transitions)
    ordered = sorted(transitions, key=lambda t: (parse_time(t.time), t.seq))

    world = _World()
    gpu_fraction_samples: list[tuple[float, float]] = []
    used_node_samples: list[tuple[float, float]] = []
    unplaceable_samples: dict[str, list[tuple[float, float]]] = {}
    wait_values: list[float] = []
    task_submitted: dict[str, float] = {}
    task_completed: dict[str, float] = {}

    def on_wait(wait: float) -> None:
        wait_values.append(wait)

    i, n = 0, len(ordered)
    while i < n:
        t_val = parse_time(ordered[i].time)
        j = i
        while j < n and ordered[j].time == ordered[i].time:
            tr = ordered[j]
            if tr.operation == OpCreateTask and tr.state == StateInstanceStatus and tr.task_id not in task_submitted:
                task_submitted[tr.task_id] = t_val
            if tr.operation == OpComplete:
                task_completed[tr.task_id] = t_val
            world.apply(tr, t_val, on_wait=on_wait)
            j += 1

        capacity, allocated = _gpu_totals(world)
        if capacity > 0:
            gpu_fraction_samples.append((t_val, 1.0 - allocated / capacity))
        used_node_samples.append((t_val, float(_used_node_count(world))))

        resources = world.resource_names()
        free_sum, free_max = _resource_free_aggregates(world, resources)
        blocked = _is_fragmentation_blocked(world, free_sum, free_max)
        for r in resources:
            unplaceable_samples.setdefault(r, []).append((t_val, free_sum[r] if blocked else 0.0))

        i = j

    unallocatable_gpu_fraction = _time_weighted_average(gpu_fraction_samples, window) if window else None
    used_node_count = _time_weighted_average(used_node_samples, window) if window else None
    unplaceable_free = (
        {
            r: avg
            for r in unplaceable_samples
            if (avg := _time_weighted_average(unplaceable_samples[r], window)) is not None
        }
        if window
        else {}
    )

    fragmentation_samples = [
        (parse_time(row.time), row.fragmentation_amount_milli / row.gpu_free_milli)
        for row in fragmentation_rows
        if row.gpu_free_milli > 0
    ]
    fragmentation_rate = _time_weighted_average(fragmentation_samples, window) if window and fragmentation_samples else None
    pending_samples = [(parse_time(row.time), row.pending_gpu_request_milli) for row in fragmentation_rows]
    pending_gpu_request_milli = _time_weighted_average(pending_samples, window) if window and pending_samples else None

    wait_time_mean = _mean(wait_values) if wait_values else None

    jct_values = [task_completed[task] - task_submitted[task] for task in task_completed if task in task_submitted]
    jct_mean = _mean(jct_values) if jct_values else None
    jct_median = statistics.median(jct_values) if jct_values else None
    makespan = max(task_completed.values()) - min(task_submitted.values()) if task_completed and task_submitted else None

    return ExperimentMetrics(
        unallocatable_gpu_fraction=unallocatable_gpu_fraction,
        used_node_count=used_node_count,
        pending_gpu_request_milli=pending_gpu_request_milli,
        fragmentation_rate=fragmentation_rate,
        wait_time_mean=wait_time_mean,
        jct_mean=jct_mean,
        jct_median=jct_median,
        makespan=makespan,
        unplaceable_free=unplaceable_free,
    )


# FGD_PROFILE and TETRIS_PROFILE must match cmd/run/main.go's
# fgdSchedulerProfile/tetrisSchedulerProfile: the record header's
# scheduler.profile string is the only way this module tells which record is
# which (units/U07.md "各指標が...FGDの論文の指標か、Tetrisの論文の指標か、
# 共通の指標かが分かる" needs the two runs identified, not just paired).
FGD_PROFILE = "FGD"
TETRIS_PROFILE = "Tetris"

# Each row: (label, which paper reports it, the getter off ExperimentMetrics).
# spec.md decision 12's 並べる指標.
_SCALAR_METRIC_ROWS: list[tuple[str, str, Callable[[ExperimentMetrics], float | None]]] = [
    ("割り当てられないGPUの割合", "FGDの論文", lambda m: m.unallocatable_gpu_fraction),
    ("使われたノードの数", "FGDの論文", lambda m: m.used_node_count),
    ("待機しているPodのGPUの要求の合計(milli)", "FGDの論文", lambda m: m.pending_gpu_request_milli),
    ("断片化率", "FGDの論文", lambda m: m.fragmentation_rate),
    ("JCTの平均(秒)", "Tetrisの論文", lambda m: m.jct_mean),
    ("JCTの中央値(秒)", "Tetrisの論文", lambda m: m.jct_median),
    ("makespan(秒)", "Tetrisの論文", lambda m: m.makespan),
    ("待機時間(秒)", "共通", lambda m: m.wait_time_mean),
]


def _diff_or_none(a: float | None, b: float | None, *, seed: int) -> DiffResult | None:
    if a is None or b is None:
        return None
    return bootstrap_diff([a - b], seed=seed)


def _render_metrics_table(fgd: ExperimentMetrics, tetris: ExperimentMetrics, *, seed: int) -> list[str]:
    lines = ["## 指標", "", "| 指標 | 出どころ | FGD | Tetris | 差(FGD − Tetris) |", "| --- | --- | --- | --- | --- |"]
    for label, origin, getter in _SCALAR_METRIC_ROWS:
        a, b = getter(fgd), getter(tetris)
        diff = _diff_or_none(a, b, seed=seed)
        lines.append(f"| {label} | {origin} | {_format_optional(a)} | {_format_optional(b)} | {_format_diff(diff) if diff else 'n/a'} |")
    for r in sorted(set(fgd.unplaceable_free) | set(tetris.unplaceable_free)):
        a, b = fgd.unplaceable_free.get(r), tetris.unplaceable_free.get(r)
        diff = _diff_or_none(a, b, seed=seed)
        lines.append(f"| 置けない空き資源の量:{r} | 共通 | {_format_optional(a)} | {_format_optional(b)} | {_format_diff(diff) if diff else 'n/a'} |")
    lines.append("")
    return lines


def _render_predictions(fgd: ExperimentMetrics, tetris: ExperimentMetrics, *, seed: int) -> list[str]:
    lines = ["## 予測", "", "流す前に書いた3つの予測（spec.mdの決まり13）と、結果の差（FGD − Tetris）の向きと大きさ。", ""]

    def line(label: str, claim: str, a: float | None, b: float | None) -> str:
        diff = _diff_or_none(a, b, seed=seed)
        if diff is None:
            return f"- {label}: {claim} — n/a（どちらかの run でこの指標が求まらなかった）"
        value = _format_diff(diff)
        direction = "FGDの方が小さい" if (diff.raw or 0) < 0 else ("Tetrisの方が小さい" if (diff.raw or 0) > 0 else "差が無い")
        return f"- {label}: {claim} — 差 {value}（{direction}）"

    lines.append(line("P1a", "割り当てられないGPUの割合は、FGDの方が小さい（FGDの主張）", fgd.unallocatable_gpu_fraction, tetris.unallocatable_gpu_fraction))
    lines.append(line("P1b", "断片化率は、FGDの方が小さい（FGDの主張）", fgd.fragmentation_rate, tetris.fragmentation_rate))
    lines.append(line("P2", "JCTの平均は、Tetrisの方が小さい（残りの仕事量の少ないPodを先に選ぶため）", fgd.jct_mean, tetris.jct_mean))
    lines.append(line("P3", "makespanには差が出ない", fgd.makespan, tetris.makespan))
    lines.append("")
    lines.append(
        "2本（版と反復がそれぞれ1つずつ）では信頼区間を出せないため、当たり外れは判定しない。"
        "向きと大きさを並べるだけにする。予測していない違いが出た場合も、それは成果として扱う。"
    )
    lines.append("")
    return lines


def _render_limitations() -> list[str]:
    return [
        "## 結果の限界",
        "",
        "- この実験は判定（当たり外れの統計的な検定）を行わない。版と反復がそれぞれ1つずつで、"
        "信頼区間を出せないため（上の「予測」を参照）。",
        "- Tetrisの再実装は、本文§3.2〜3.4からの拡張を含む: a − ε·pを最大化する形で符号を解釈し、"
        "GPUをCPU・メモリと並ぶ1つの資源としてノードの空きの合計に含めている。公平性のつまみ"
        "（f）とDAGのbarrierは使わず、ディスク・ネットワーク・リモート資源のペナルティは扱わない。",
        "- 縮めたクラスタ（openbの約1/20、ノードの形ごとの割合を保って縮めたもの）の上で動かしている。"
        "元の1213台のクラスタでの結果とは異なりうる。",
        "",
    ]


def render_experiment_report(fgd: ExperimentMetrics, tetris: ExperimentMetrics, *, seed: int) -> str:
    """Renders U07's report (units/U07.md scenario 3/4): both papers'
    metrics in one FGD/Tetris/diff table with each metric's origin, the
    predictions section, and the limitations section."""
    lines = ["# FGDとTetrisを比べる報告", ""]
    lines += _render_metrics_table(fgd, tetris, seed=seed)
    lines += _render_predictions(fgd, tetris, seed=seed)
    lines += _render_limitations()
    return "\n".join(lines)


def write_experiment_report(fgd: ExperimentMetrics, tetris: ExperimentMetrics, writer, *, seed: int) -> None:
    writer.write_text("report.md", render_experiment_report(fgd, tetris, seed=seed))


if __name__ == "__main__":
    main()
