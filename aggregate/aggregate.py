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
import functools
import io
import itertools
import json
import math
import re
import statistics
import sys
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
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
OpReject = "reject"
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
    input_id: str
    seed: str
    params: dict[str, str]
    evaluator_version: str
    caller_commit: str
    hardware: str
    scheduler_profile: str


@dataclass(frozen=True)
class RunRecord:
    header: RunHeader
    transitions: list[Transition]
    # True when the file's last line was not valid JSON: the write was very likely
    # interrupted mid-line. That line is dropped;
    # callers should exclude a truncated record instead of treating its cut-off
    # point as a genuine end of observation.
    truncated: bool = False


def _parsed_resources(raw: dict[str, str] | None) -> dict[str, float]:
    return {k: parse_quantity(v) for k, v in (raw or {}).items()}


# The key of one GPU, "gpu#<number>": the form scenarios/adapter.Key writes for the GPU adapter.
_GPU_RESOURCE_KEY_RE = re.compile(r"^gpu#\d+$")

MACHINE_FILE_NAME = "machine.txt"


def _gpu_sum(resources: dict[str, float]) -> float:
    """Sums only resources' GPU-indexed entries (keys matching
    _GPU_RESOURCE_KEY_RE, e.g. "gpu#0"), for incrementally maintaining
    _World's running GPU totals."""
    return sum(v for r, v in resources.items() if _GPU_RESOURCE_KEY_RE.match(r))


class _World:
    """Mutable reconstruction of the cluster's state as of one point in virtual
    time, built by replaying a run's transitions in order.

    GPU totals, the used-node count, and the set of currently-pending
    instances are maintained incrementally here (updated by the handler that
    changes them) rather than recomputed by scanning every node or every
    instance ever created each time a caller asks. At the scale of a trace of
    thousands of Pods a full scan of `instance_status` (which only ever grows,
    to the trace's total Pod count, and never shrinks) on every one of
    ~15,000+ time points made compute_experiment_metrics' replay loop
    O(time points x Pods), too slow to finish; the same loop also rescanned
    every node's resources from scratch each time point.
    """

    def __init__(self) -> None:
        self.node_capacity: dict[str, dict[str, float]] = {}
        self.node_allocated: dict[str, dict[str, float]] = {}
        self.instance_status: dict[str, str] = {}
        self.instance_node: dict[str, str] = {}
        self.instance_task: dict[str, str] = {}
        self.instance_allocation: dict[str, tuple[str, dict[str, float]]] = {}
        self.task_request: dict[str, dict[str, float]] = {}
        self.pending_since: dict[str, float] = {}
        # pending_instances is the live set _apply_create_task_or_recreate/
        # _apply_start/_apply_complete/_apply_delete keep up to date, instead
        # of pending_task_requests() filtering instance_status from scratch.
        self.pending_instances: set[str] = set()
        self._gpu_capacity_total = 0.0
        self._gpu_allocated_total = 0.0
        # _node_instance_count is exact integer bookkeeping: _used_node_count
        # used to sum node_allocated's float amounts and test for > 0, but
        # release's float subtraction (this module's own add/subtract of parsed
        # quantities) leaves a nonzero residue for Pods whose cpu is not a
        # multiple of a power of two (milli-CPU amounts are not exact in binary
        # floating point). This bookkeeping is immune to that because it counts
        # *instances*, not resource amounts.
        self._node_instance_count: dict[str, int] = {}
        self._used_node_count = 0

    def apply(self, tr: Transition, time_val: float, on_wait=None) -> None:
        # Dispatches on operation name. Each handler still checks
        # tr.state itself where one operation writes more than one mutable state.
        handler = self._HANDLERS.get(tr.operation)
        if handler is not None:
            handler(self, tr, time_val, on_wait)

    def _apply_register_node(self, tr: Transition, time_val: float, on_wait) -> None:
        if tr.state != StateResourceCapacity:
            return
        old = self.node_capacity.get(tr.component_id)
        if old is not None:
            self._gpu_capacity_total -= _gpu_sum(old)
        new = _parsed_resources(tr.after)
        self.node_capacity[tr.component_id] = new
        self._gpu_capacity_total += _gpu_sum(new)
        self.node_allocated.setdefault(tr.component_id, {})

    def _apply_deregister_node(self, tr: Transition, time_val: float, on_wait) -> None:
        old_capacity = self.node_capacity.pop(tr.component_id, None)
        if old_capacity is not None:
            self._gpu_capacity_total -= _gpu_sum(old_capacity)
        old_allocated = self.node_allocated.pop(tr.component_id, None)
        if old_allocated is not None:
            self._gpu_allocated_total -= _gpu_sum(old_allocated)
        if self._node_instance_count.pop(tr.component_id, 0) > 0:
            self._used_node_count -= 1

    def _apply_create_task_or_recreate(self, tr: Transition, time_val: float, on_wait) -> None:
        if tr.state != StateInstanceStatus:
            return
        self.instance_status[tr.component_id] = "pending"
        self.instance_task[tr.component_id] = tr.task_id
        self.pending_since[tr.component_id] = time_val
        self.pending_instances.add(tr.component_id)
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
            self._gpu_allocated_total += _gpu_sum(alloc)
            count = self._node_instance_count.get(node_id, 0) + 1
            self._node_instance_count[node_id] = count
            if count == 1:
                self._used_node_count += 1

    def _apply_start(self, tr: Transition, time_val: float, on_wait) -> None:
        instance_id = tr.component_id
        self.instance_status[instance_id] = "running"
        self.pending_instances.discard(instance_id)
        start = self.pending_since.pop(instance_id, None)
        if start is not None and on_wait is not None:
            on_wait(time_val - start)

    def _apply_complete(self, tr: Transition, time_val: float, on_wait) -> None:
        self.instance_status[tr.component_id] = "completed"
        self.pending_instances.discard(tr.component_id)

    def _apply_reject(self, tr: Transition, time_val: float, on_wait) -> None:
        if tr.state != StateInstanceStatus:
            return
        self.instance_status[tr.component_id] = "rejected"
        self.pending_instances.discard(tr.component_id)
        self.pending_since.pop(tr.component_id, None)

    def _apply_delete(self, tr: Transition, time_val: float, on_wait) -> None:
        if tr.state == StateInstanceStatus:
            self.instance_status[tr.component_id] = "deleted"
            self.pending_instances.discard(tr.component_id)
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
            self._gpu_allocated_total -= _gpu_sum(alloc)
            count = self._node_instance_count.get(node_id, 0) - 1
            self._node_instance_count[node_id] = count
            if count == 0:
                self._used_node_count -= 1

    _HANDLERS: ClassVar = {
        OpRegisterNode: _apply_register_node,
        OpDeregisterNode: _apply_deregister_node,
        OpCreateTask: _apply_create_task_or_recreate,
        OpRecreate: _apply_create_task_or_recreate,
        OpAssignNode: _apply_assign_node,
        OpStart: _apply_start,
        OpComplete: _apply_complete,
        OpReject: _apply_reject,
        OpDelete: _apply_delete,
        OpRelease: _apply_release,
    }

    def gpu_totals(self) -> tuple[float, float]:
        """The cluster's total GPU capacity and allocated amount, maintained
        incrementally (O(1)) rather than rescanned from every node, for
        割り当てられないGPUの割合."""
        return self._gpu_capacity_total, self._gpu_allocated_total

    def used_node_count(self) -> int:
        """使われたノードの数: ノードのうち、割り当てのあるPodが1つ以上あるもの。
        O(1) で増減して持つ。"""
        return self._used_node_count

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
        """Every currently-pending instance's task request, read off the live
        pending_instances set instead of
        filtering instance_status — which keeps every instance this run has
        ever created, so a from-scratch filter costs O(every instance ever
        created) each time this is called, not O(instances pending right
        now)."""
        return [
            self.task_request.get(task_id, {})
            for instance_id in self.pending_instances
            if (task_id := self.instance_task.get(instance_id)) is not None
        ]


def _resource_free_aggregates(world: _World, resources: set[str]) -> tuple[dict[str, float], dict[str, float]]:
    """Per resource, the cluster-wide total free amount and the single largest
    per-node free amount — computed once per interval and reused for every
    pending task, instead of being rescanned for each one."""
    free_sum: dict[str, float] = {}
    free_max: dict[str, float] = {}
    for r in resources:
        amounts = list(world.free_by_node(r).values())
        free_sum[r] = sum(amounts)
        free_max[r] = max(amounts, default=0.0)
    return free_sum, free_max


def _is_fragmentation_blocked(pending_requests: Sequence[dict[str, float]], free_sum: dict[str, float], free_max: dict[str, float]) -> bool:
    """True if some pending task's request fits the cluster's aggregate free
    resources but fits no single node (the 置けない空き資源の量 of the glossary).

    Takes the caller's own pending_requests (world.pending_task_requests())
    rather than world itself, so a caller that already computed it once this
    time point (e.g. to derive which resources even need checking) does not
    pay for a second pass over the live pending set.

    Checks each required resource's own max independently rather than scanning
    every node to find one that satisfies all of a task's resources at once:
    that scan made this O(pending tasks x nodes x resources) per interval,
    which does not finish at the scale of a trace of thousands of Pods. This
    can miss a real fragmentation case where every resource individually has
    *some* node with enough of it, but no *single* node has enough of all of
    them together; it never reports fragmentation that is not real, because a
    resource whose own max is too small rules out every node on that resource
    alone.
    """
    for request in pending_requests:
        if not any(amount > 0 for amount in request.values()):
            continue
        fits_aggregate = all(amount <= 0 or free_sum.get(r, 0.0) >= amount for r, amount in request.items())
        if not fits_aggregate:
            continue
        fits_some_node = all(amount <= 0 or free_max.get(r, 0.0) >= amount for r, amount in request.items())
        if not fits_some_node:
            return True
    return False


@dataclass(frozen=True)
class DiffResult:
    """A - B for one metric, over the iterations two schedulers share.

    raw holds the single value when there is exactly one iteration; ci holds the
    bootstrap 95% confidence interval when there are more than one. Exactly one
    of the two is set — enforced below,
    so a DiffResult that violates it fails at construction instead of later,
    confusingly, inside _format_diff reading the unset field.
    """

    raw: float | None
    ci: tuple[float, float] | None

    def __post_init__(self) -> None:
        if (self.raw is None) == (self.ci is None):
            raise ValueError("DiffResult requires exactly one of raw or ci to be set")


def bootstrap_diff(per_iteration_diffs: Sequence[float], *, seed: int, iterations: int = 10000) -> DiffResult:
    """Combines per-iteration diffs (scheduler A's metric minus scheduler B's, one
    value per iteration both ran) into the value to report: the diff itself when
    there is one iteration, otherwise a bootstrap 95% CI.

    Takes a plain seed rather than an injected random number generator: a fresh
    generator is built from it on every call, so this metric's CI depends only
    on (per_iteration_diffs, seed) and not on how many other metrics were
    bootstrapped first against a shared generator. That keeps this seam stable
    when the number of iterations grows: adding one only changes the
    length of per_iteration_diffs, not this function's inputs' shape, and no other
    metric's result shifts because of it.
    """
    if len(per_iteration_diffs) == 1:
        return DiffResult(raw=per_iteration_diffs[0], ci=None)
    rng = np.random.default_rng(seed)
    diffs_arr = np.asarray(per_iteration_diffs, dtype=float)
    resampled_means = rng.choice(diffs_arr, size=(iterations, len(diffs_arr)), replace=True).mean(axis=1)
    low, high = np.percentile(resampled_means, [2.5, 97.5])
    return DiffResult(raw=None, ci=(float(low), float(high)))


def _mean(values: list[float]) -> float:
    return sum(values) / len(values)


def _format_diff(diff: DiffResult) -> str:
    if diff.raw is not None:
        return f"{diff.raw:.4f}"
    return f"[{diff.ci[0]:.4f}, {diff.ci[1]:.4f}]"


def _format_optional(value: float | None, digits: int = 4) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}"


class FileReportWriter:
    """The real report-writing adapter: writes to files under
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


def _parse_args(argv: list[str]):
    import argparse

    parser = argparse.ArgumentParser(description="Aggregate transition records into a report.")
    parser.add_argument("--records-dir", required=True, help="Folder of *.jsonl transition records.")
    parser.add_argument("--output-dir", required=True, help="Folder to write report.md into.")
    parser.add_argument("--seed", type=int, default=0, help="Seed for the bootstrap CI's random number generator.")
    parser.add_argument(
        "--fragmentation-dir",
        default=None,
        help="Folder with the fragmentation time series of each record, as cmd/fragrate writes them: "
        "<record file name without .jsonl>.csv. Without it, fragmentation_rate and pending_gpu_request_milli are n/a.",
    )
    parser.add_argument(
        "--report-text",
        default=None,
        help="JSON file with the text of the report that belongs to the experiment: its title, "
        "where each metric comes from, the comparisons and the limitations. Without it, the report has "
        "a neutral title and neither comparisons nor limitations.",
    )
    parser.add_argument(
        "--tie-rate-dir",
        default=None,
        help="Folder with the share of placements decided by a tie, as cmd/tierate writes it: "
        "<environment>/<name-order scheduler profile>.csv. Without a file, the tie rate of that row is left empty.",
    )
    parser.add_argument(
        "--rank-dir",
        default=None,
        help="Folder with where each scheduler's choices stood in the name order of the nodes the Pod fitted on, "
        "as cmd/namerank writes it: <environment>/<scheduler profile>.csv.",
    )
    parser.add_argument(
        "--record-match",
        default=None,
        help="JSON file with, for each scheduler whose records of two environments were compared one by one, "
        "how many were compared and matched and the first mismatch.",
    )
    return parser.parse_args(argv)


def _read_record_texts_or_none(read_record_texts, records_dir: str) -> Sequence[tuple[Path, str]] | None:
    try:
        return read_record_texts(Path(records_dir))
    except (OSError, UnicodeDecodeError) as e:
        # Only a real I/O failure or a record file that is not valid UTF-8 is a failure
        # of reading: a bug inside the adapter itself propagates and crashes instead of
        # being relabeled as "failed to read records" with no traceback.
        print(f"error: failed to read records from {records_dir}: {e}", file=sys.stderr)
        return None


def _parse_records(texts: Sequence[tuple[Path, str]]) -> list[tuple[Path, RunRecord]] | None:
    parsed = []
    for path, text in texts:
        try:
            parsed.append((path, parse_record(text)))
        except (json.JSONDecodeError, KeyError, ValueError) as e:
            # Only parse_record's own documented failure modes (a malformed line, a
            # missing field, a cut-off record it cannot recover from): a bug inside
            # parse_record itself propagates and crashes instead of being relabeled.
            print(f"error: failed to parse {path}: {e}", file=sys.stderr)
            return None
    return parsed


def _complete_records(parsed: list[tuple[Path, RunRecord]], records_dir: str) -> list[tuple[Path, RunRecord]]:
    """The records to report on: those whose write was not cut off and that observed
    something. A record interrupted right after its header parses as complete but
    observed nothing; its metrics are no measurement, and nothing in them would tell the
    difference against another scheduler that it is missing."""
    complete = [(path, r) for path, r in parsed if not r.truncated and r.transitions]
    truncated_count = sum(1 for _, r in parsed if r.truncated)
    transitionless_count = sum(1 for _, r in parsed if not r.truncated and not r.transitions)
    if truncated_count:
        print(f"warning: skipped {truncated_count} truncated record(s) under {records_dir}", file=sys.stderr)
    if transitionless_count:
        print(f"warning: skipped {transitionless_count} record(s) with no transitions under {records_dir}", file=sys.stderr)
    return complete


def _environment_of(record: RunRecord) -> str:
    return record.header.params.get("environment", "")


def _find_duplicate_run(records: list[tuple[Path, RunRecord]]) -> str | None:
    """A description of two records of the same environment, scheduler and iteration, or None."""
    seen: dict[tuple[str, str, int], Path] = {}
    for path, r in records:
        key = (_environment_of(r), r.header.scheduler_profile, r.header.iteration)
        if key in seen:
            return f"{seen[key]} and {path} are both iteration {key[2]} of scheduler {key[1]} in environment {key[0]!r}"
        seen[key] = path
    return None


def _read_fragmentation_rows(path: Path) -> list[FragmentationRow] | None:
    try:
        return parse_fragmentation_csv(path.read_text(encoding="utf-8"))
    except OSError as e:
        print(f"error: failed to read the fragmentation series from {path}: {e}", file=sys.stderr)
    except (KeyError, TypeError, ValueError) as e:
        # A malformed series: a missing column, a row with fewer columns than the header
        # (csv.DictReader fills those in as None, so float() raises TypeError), or a value
        # that is not a number. The error names the file instead of leaving a traceback.
        print(f"error: failed to parse the fragmentation series from {path}: {e}", file=sys.stderr)
    return None


def _read_machine_text(records_dir: str) -> str | None:
    path = Path(records_dir) / MACHINE_FILE_NAME
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        text = ""
    except (OSError, UnicodeDecodeError) as e:
        print(f"error: failed to read the machine description from {path}: {e}", file=sys.stderr)
        return None
    if not text.strip():
        print(f"warning: no {MACHINE_FILE_NAME} under {records_dir}; the report has no machine section", file=sys.stderr)
        return ""
    return text


def _read_report_text(path: str | None) -> ReportText | None:
    if path is None:
        return ReportText.neutral()
    try:
        return parse_report_text(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        print(f"error: failed to read the report text from {path}: {e}", file=sys.stderr)
        return None


def _run_metrics(
    records: list[tuple[Path, RunRecord]], fragmentation_dir: str | None, submission_point_percent: float | None
) -> list[RunMetrics] | None:
    """The metrics of every record, each with the series named after its file; None if a series cannot be read."""
    runs = []
    for path, r in records:
        rows: list[FragmentationRow] = []
        if fragmentation_dir:
            read = _read_fragmentation_rows(Path(fragmentation_dir) / f"{path.stem}.csv")
            if read is None:
                return None
            rows = read
        runs.append(
            RunMetrics(
                r.header.scheduler_profile,
                r.header.iteration,
                compute_experiment_metrics(r.transitions, rows, submission_point_percent),
                _environment_of(r),
            )
        )
    return runs


def run(
    argv: list[str],
    *,
    read_record_texts: Callable[[Path], Sequence[tuple[Path, str]]] | None = None,
    writer_factory: Callable[[Path], object] = FileReportWriter,
) -> int:
    """The report command: reads every record under --records-dir and writes the report
    under --output-dir, for any number of schedulers and iterations. With seed-summary as the
    first argument, it lays the seed-result.json files of several seeds side by side instead.

    read_record_texts and writer_factory are injected so tests can pass Fakes; the
    defaults are the real file-based adapters. read_record_texts is deliberately thin (it
    only returns each file's path and raw text) because parsing (parse_record) is this
    module's own logic and always runs for real, never behind a Fake. The path travels
    with the text so a parse failure can say which file it came from.
    """
    if argv[:1] == ["seed-summary"]:
        return _run_seed_summary(argv[1:], writer_factory=writer_factory)
    if read_record_texts is None:
        read_record_texts = read_record_texts_from_folder
    args = _parse_args(argv)

    texts = _read_record_texts_or_none(read_record_texts, args.records_dir)
    if texts is None:
        return 1
    if not texts:
        print(f"error: no records found in {args.records_dir}", file=sys.stderr)
        return 1
    parsed = _parse_records(texts)
    if parsed is None:
        return 1
    records = _complete_records(parsed, args.records_dir)
    if not records:
        print(f"error: no complete records with transitions to aggregate under {args.records_dir}", file=sys.stderr)
        return 1
    duplicate = _find_duplicate_run(records)
    if duplicate is not None:
        print(f"error: {duplicate}", file=sys.stderr)
        return 1
    report_text = _read_report_text(args.report_text)
    if report_text is None:
        return 1

    if not args.fragmentation_dir:
        # Without the series, fragmentation_rate and pending_gpu_request_milli are
        # n/a in the report. Warn the way a skipped record does, so a forgotten flag does
        # not look like a clean run.
        unavailable = "fragmentation_rate and pending_gpu_request_milli"
        if report_text.submission_point_percent is not None:
            unavailable += " and point_fragmentation_rate"
        print(f"warning: --fragmentation-dir not given; {unavailable} will be n/a", file=sys.stderr)

    if report_text.tie_break is not None and args.tie_rate_dir is None:
        print("warning: --tie-rate-dir not given; the tie rates will be empty", file=sys.stderr)

    machine = _read_machine_text(args.records_dir)
    if machine is None:
        return 1

    runs = _run_metrics(records, args.fragmentation_dir, report_text.submission_point_percent)
    if runs is None:
        return 1

    tie_rates = _read_tie_rates(args.tie_rate_dir, runs, report_text.tie_break)
    if tie_rates is None:
        return 1

    ranks = _read_ranks(args.rank_dir, runs)
    if ranks is None:
        return 1

    record_match = _read_record_match(args.record_match)
    if record_match is None:
        return 1

    writer = writer_factory(Path(args.output_dir))
    try:
        writer.write_text(
            "report.md",
            render_report(runs, report_text, seed=args.seed, machine=machine, tie_rates=tie_rates, ranks=ranks, record_match=record_match),
        )
        writer.write_text(
            SEED_RESULT_FILE_NAME,
            json.dumps(
                build_seed_result(
                    runs, report_text, {r.header.seed for _, r in records}, tie_rates=tie_rates, ranks=ranks, record_match=record_match
                ),
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
        )
    except OSError as e:
        # Only a failure to write the files themselves is reported as "the report command
        # failed": a bug inside metrics computation propagates and crashes instead of being
        # relabeled as an output-directory problem with no traceback.
        print(f"error: failed to write report to {args.output_dir}: {e}", file=sys.stderr)
        return 1
    return 0


SEED_SUMMARY_FILE_NAME = "seed-summary.md"


def _parse_seed_summary_args(argv: list[str]):
    import argparse

    parser = argparse.ArgumentParser(description="Lay the results of several seeds side by side.")
    parser.add_argument("--seed-result", action="append", required=True, help="seed-result.json of one seed. Give it once per seed.")
    parser.add_argument("--output-dir", required=True, help="Folder to write seed-summary.md into.")
    parser.add_argument("--report-text", default=None, help="JSON file with the title and the limitations of the experiment, as run takes it.")
    parser.add_argument(
        "--expected-seeds", default=None, help="Comma-separated seeds that should have a result; the ones without one are named."
    )
    return parser.parse_args(argv)


def _seed_order(seed: str) -> tuple[int, str]:
    return (0, f"{int(seed):020d}") if seed.isdigit() else (1, seed)


def _render_series(seeds: Sequence[str], series: dict[str, dict[str, list[float | None]]], excluded: Collection[str]) -> list[str]:
    """One table per environment: a row per name with its value in each seed and the mean, minimum and maximum of the values present in the seeds that are not excluded."""
    lines: list[str] = []
    for environment in sorted(series):
        lines += [
            f"### {environment}",
            "",
            f"| スケジューラ | {' | '.join(seeds)} | 平均 | 最小 | 最大 |",
            "| --- |" + " --- |" * (len(seeds) + 3),
        ]
        for name in sorted(series[environment]):
            values = series[environment][name]
            present = [v for seed, v in zip(seeds, values, strict=True) if v is not None and seed not in excluded]
            cells = [
                name,
                *(_format_optional(v) for v in values),
                _format_optional(_mean(present) if present else None),
                _format_optional(min(present) if present else None),
                _format_optional(max(present) if present else None),
            ]
            lines.append(f"| {' | '.join(cells)} |")
        lines.append("")
    return lines


def _series(
    results: Sequence[dict], cells_of: Callable[[dict], Iterable[tuple[str, str, float | None]]]
) -> dict[str, dict[str, list[float | None]]]:
    """The value of each (environment, name) in each seed, from the (environment, name, value) cells cells_of reads out of a
    seed's result; a row with no value in any seed is left out."""
    series: dict[str, dict[str, list[float | None]]] = {}
    for index, result in enumerate(results):
        for environment, name, value in cells_of(result):
            series.setdefault(environment, {}).setdefault(name, [None] * len(results))[index] = value
    return {
        environment: {name: values for name, values in rows.items() if any(v is not None for v in values)}
        for environment, rows in series.items()
        if any(any(v is not None for v in values) for values in rows.values())
    }


def _scheduler_cells(result: dict, read: Callable[[dict], float | None]) -> Iterator[tuple[str, str, float | None]]:
    for environment, by_scheduler in result["environments"].items():
        for scheduler, entry in by_scheduler.items():
            yield environment, scheduler, read(entry)


def _harm_cells(result: dict) -> Iterator[tuple[str, str, float | None]]:
    for pair in result["tie_break"]["pairs"]:
        for environment, entry in pair["environments"].items():
            yield environment, pair["name_order"], entry["harm"]


def _metric_keys(results: Sequence[dict]) -> list[str]:
    """The metrics to lay side by side: the one the tie break is measured in, or every metric the results have."""
    tie_break = results[0].get("tie_break")
    if tie_break:
        return [tie_break["metric"]]
    return sorted(
        {
            key
            for result in results
            for by_scheduler in result["environments"].values()
            for entry in by_scheduler.values()
            for key in entry["metrics"]
        }
    )


def _metric_cells(result: dict, *, key: str) -> Iterator[tuple[str, str, float | None]]:
    return _scheduler_cells(result, lambda entry: entry["metrics"].get(key))


def _render_section(
    title: str, seeds: Sequence[str], series: dict[str, dict[str, list[float | None]]], excluded: Collection[str]
) -> list[str]:
    return [f"## {title}", "", *_render_series(seeds, series, excluded)] if series else []


def _is_mismatch(match: dict) -> bool:
    return match["matched"] < match["compared"]


def _mismatched_seeds(results: Sequence[dict]) -> list[str]:
    return [result["seed"] for result in results if any(_is_mismatch(m) for m in result["record_match"].values())]


def _match_cell(match: dict | None) -> str:
    if match is None:
        return ""
    if not _is_mismatch(match):
        return f"{match['matched']}/{match['compared']}"
    return f"食い違い {match['matched']}/{match['compared']}: {match['first_mismatch']}"


def _render_record_match_by_seed(results: Sequence[dict]) -> list[str]:
    schedulers = sorted({name for result in results for name in result["record_match"]})
    if not schedulers:
        return []
    lines = ["## 記録の一致", "", f"| シード | {' | '.join(schedulers)} |", "| --- |" + " --- |" * len(schedulers)]
    for result in results:
        lines.append(f"| {result['seed']} | {' | '.join(_match_cell(result['record_match'].get(name)) for name in schedulers)} |")
    return [*lines, ""]


def _render_seed_summary(results: Sequence[dict], missing: Sequence[str], text: ReportText | None) -> str:
    seeds = [result["seed"] for result in results]
    lines = [f"# {text.title if text else 'シードごとの結果'}", ""]
    if missing:
        lines += [f"欠けたシード: {', '.join(missing)}（結果が無い。残りのシードで平均・最小・最大を出した）", ""]
    excluded = _mismatched_seeds(results)
    if excluded:
        lines += [f"平均・最小・最大に入れなかったシード: {', '.join(excluded)}（記録が食い違った。値は表に並べてある）", ""]
    lines += _render_record_match_by_seed(results)
    tie_break = results[0].get("tie_break")
    metric_keys = _metric_keys(results)
    for key in metric_keys:
        series = _series(results, functools.partial(_metric_cells, key=key))
        lines += _render_section(key, seeds, series, excluded)
    if tie_break:
        lines += _render_section("同点を乱数で割ったときの悪化の幅", seeds, _series(results, _harm_cells), excluded)
    ranks = _series(results, lambda result: _scheduler_cells(result, lambda entry: (entry["rank"] or {}).get("mean")))
    lines += _render_section("名前の順位の平均", seeds, ranks, excluded)
    ties = _series(results, lambda result: _scheduler_cells(result, lambda entry: entry["tie_rate"]))
    lines += _render_section("同点の割合", seeds, ties, excluded)
    if text and text.limitations:
        lines += ["## 結果の限界", "", *(f"- {item}" for item in text.limitations), ""]
    return "\n".join(lines)


def _check_seed_result_shape(doc: dict) -> None:
    """Raises ValueError unless doc has the parts the summary reads, in the shape it reads them."""
    environments = doc.get("environments")
    if not isinstance(environments, dict) or not all(
        isinstance(by_scheduler, dict)
        and all(
            isinstance(entry, dict) and isinstance(entry.get("metrics"), dict) and "tie_rate" in entry and "rank" in entry
            for entry in by_scheduler.values()
        )
        for by_scheduler in environments.values()
    ):
        raise ValueError("'environments' is not an object of schedulers with metrics, tie_rate and rank")
    record_match = doc.get("record_match")
    if not isinstance(record_match, dict) or not all(
        isinstance(match, dict) and {"compared", "matched", "first_mismatch"} <= match.keys() for match in record_match.values()
    ):
        raise ValueError("'record_match' is not an object of matches with compared, matched and first_mismatch")
    tie_break = doc.get("tie_break")
    if tie_break is not None and not (
        isinstance(tie_break, dict)
        and isinstance(tie_break.get("metric"), str)
        and isinstance(tie_break.get("pairs"), list)
        and all(
            isinstance(pair, dict)
            and isinstance(pair.get("name_order"), str)
            and isinstance(pair.get("environments"), dict)
            and all(isinstance(entry, dict) and "harm" in entry for entry in pair["environments"].values())
            for pair in tie_break["pairs"]
        )
    ):
        raise ValueError("'tie_break' is not an object with a metric and pairs with name_order and the harm in each environment")


def _read_seed_result(path: str) -> dict | None:
    """The seed-result.json at path; None (after saying why on stderr) if it cannot be read or is not of one seed."""
    try:
        doc = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(doc, dict) or doc.get("format") != SEED_RESULT_FORMAT:
            raise ValueError(f"not a {SEED_RESULT_FORMAT} file")
        if not isinstance(doc.get("seed"), str):
            raise ValueError("the result is not of exactly one seed")  # noqa: TRY004
        _check_seed_result_shape(doc)
    except (OSError, UnicodeDecodeError, ValueError) as e:
        print(f"error: failed to read the seed result from {path}: {e!r}", file=sys.stderr)
        return None
    return doc


def _tie_break_measure(doc: dict) -> str | None:
    tie_break = doc.get("tie_break")
    return None if tie_break is None else tie_break["metric"]


def _read_seed_results(paths: Sequence[str]) -> list[dict] | None:
    read = [(path, _read_seed_result(path)) for path in paths]
    if any(result is None for _, result in read):
        return None
    seen: set[str] = set()
    for _, result in read:
        if result["seed"] in seen:
            print(f"error: two results are of seed {result['seed']}", file=sys.stderr)
            return None
        seen.add(result["seed"])
    ordered = sorted(read, key=lambda item: _seed_order(item[1]["seed"]))
    first_path, first = ordered[0]
    for path, result in ordered[1:]:
        if _tie_break_measure(result) != _tie_break_measure(first):
            print(
                f"error: {path} (seed {result['seed']}) and {first_path} (seed {first['seed']}) differ in whether and in which metric "
                "the tie break was measured",
                file=sys.stderr,
            )
            return None
    return [result for _, result in ordered]


def _run_seed_summary(argv: list[str], *, writer_factory: Callable[[Path], object]) -> int:
    """The seed summary command: reads the seed-result.json of each seed given with --seed-result and writes
    seed-summary.md under --output-dir."""
    args = _parse_seed_summary_args(argv)
    results = _read_seed_results(args.seed_result)
    if results is None:
        return 1
    text = None if args.report_text is None else _read_report_text(args.report_text)
    if args.report_text is not None and text is None:
        return 1
    expected = sorted(filter(None, (seed.strip() for seed in (args.expected_seeds or "").split(","))), key=_seed_order)
    missing = [seed for seed in expected if seed not in {result["seed"] for result in results}]
    try:
        writer_factory(Path(args.output_dir)).write_text(SEED_SUMMARY_FILE_NAME, _render_seed_summary(results, missing, text))
    except OSError as e:
        print(f"error: failed to write the seed summary to {args.output_dir}: {e}", file=sys.stderr)
        return 1
    return 0


def main() -> None:
    sys.exit(run(sys.argv[1:]))


def parse_record(text: str) -> RunRecord:
    """Parses one run's raw JSONL record text (header line + transition lines)
    into a RunRecord. This is the pure parsing step: it always runs for real,
    never behind a Fake, so every parsing edge case — missing fields, an unknown operation
    name, a cut-off last line — gets real unit test coverage.

    If the last non-empty line is not valid JSON, the write was very likely
    interrupted mid-line. That line is dropped and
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
            # TypeError from subscripting it further down.
            # Hence also the noqa. TRY004 is for type bugs in calling code,
            # which should crash as a TypeError; this is bad data in the file
            # itself, which run() should report as a parse failure instead.
            raise ValueError(f"line {i + 1} is not a JSON object: {line!r}")  # noqa: TRY004

    h = lines[0]
    for field in ("input", "execution", "scheduler"):
        if not isinstance(h[field], dict):
            # The header line being an object is not enough: these three
            # sections are read one level deeper, so a bare value here reached
            # the same TypeError the check above exists to prevent.
            raise ValueError(f'header field "{field}" is not a JSON object: {h[field]!r}')  # noqa: TRY004
    header = RunHeader(
        evaluation_id=h["evaluation_id"],
        scenario_id=h["scenario_id"],
        iteration=h["iteration"],
        input_id=h["input"]["id"],
        seed=h["input"]["seed"],
        params=h["input"]["params"],
        evaluator_version=h["execution"]["evaluator_version"],
        caller_commit=h["execution"]["caller_commit"],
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
    parse failure can say which file it came from."""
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


# --- the metrics of a run, and the fragmentation series it is paired with ---


@dataclass(frozen=True)
class FragmentationRow:
    """One time point of fragrate's (cmd/fragrate, the reference repo's Go
    command) fragmentation time series: the amount of fragmentation (FGD's
    ported FragmentationAmount, summed over every GPU node), the cluster's
    total free GPU share, and the total GPU share requested by Pods still
    pending at this time, all in milli-GPU units. It comes from the fragrate
    command, which measures it on the same record: the fragmentation amount
    needs the arrival distribution of every task's request."""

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


def _time_integral(samples: Sequence[tuple[float, float]], window: tuple[float, float]) -> float | None:
    """Integrates a step function over window: samples is a set of (time,
    value) points, each value holding from its own time until the next
    sample's time (and the last sample's value holding through window's end).
    The result's unit is the value's unit times seconds. None when samples is
    empty or window is empty (end <= start).

    Separate from _time_weighted_average because the two metrics' own
    definitions differ in exactly this way:
    GLOSSARY.md defines 置けない空き資源の量 as an integral ("資源ごとの空きの
    合計を時間で積分した量"), while the load metrics are averages over the
    submission period.
    """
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
    return total


def _time_weighted_average(samples: Sequence[tuple[float, float]], window: tuple[float, float]) -> float | None:
    """Averages a step function over window, weighted by overlap duration (the
    _time_integral over window, divided by window's own length). None when
    samples is empty or window is empty (end <= start)."""
    total = _time_integral(samples, window)
    if total is None:
        return None
    start, end = window
    return total / (end - start)


def _fragmentation_rate(row: FragmentationRow) -> float:
    return row.fragmentation_amount_milli / row.gpu_free_milli if row.gpu_free_milli > 0 else 0.0


def _rate_at(samples: Sequence[tuple[float, float]], time: float) -> float | None:
    earlier = [sample for sample in samples if sample[0] <= time]
    return max(earlier, key=lambda sample: sample[0])[1] if earlier else None


def _requested_gpu_milli(tr: Transition) -> float:
    detail = (tr.task_immutable or {}).get("request_detail") or {}
    if "gpu" not in detail:
        return 0.0
    gpu = detail["gpu"]
    shares = gpu.get("shares") if isinstance(gpu, dict) else None
    if not isinstance(shares, list):
        raise ValueError(  # noqa: TRY004
            f"task {tr.task_id}: its gpu request detail {gpu!r} has no list of shares, so the GPUs it asks for cannot be added up"
        )
    return sum(parse_quantity(share) for share in shares)


@dataclass(frozen=True)
class PointMetrics:
    unallocatable_gpu_fraction: float | None
    used_node_count: float
    waiting_task_count: float
    completed_task_count: float
    fragmentation_rate: float | None = None


class _SubmissionPoint:
    def __init__(self, percent: float | None) -> None:
        self._percent = percent
        self._requested_gpu_milli = 0.0

    def add(self, tr: Transition) -> None:
        if self._percent is not None:
            self._requested_gpu_milli += _requested_gpu_milli(tr)

    def rounded_percent(self, gpu_capacity_milli: float) -> int | None:
        if self._percent is None or gpu_capacity_milli <= 0:
            return None
        return round(self._requested_gpu_milli / gpu_capacity_milli * 100)

    def pick(self, samples: Sequence[tuple[int, float, PointMetrics]]) -> list[tuple[float, PointMetrics]]:
        if self._percent is None:
            return []
        exact = [(time, point) for percent, time, point in samples if percent == self._percent]
        return exact or [(time, point) for percent, time, point in samples if abs(percent - self._percent) <= 1]


def _mean_of_present(values: Sequence[float | None]) -> float | None:
    present = [v for v in values if v is not None]
    return _mean(present) if present else None


def _mean_point(samples: Sequence[PointMetrics]) -> PointMetrics | None:
    if not samples:
        return None
    return PointMetrics(
        unallocatable_gpu_fraction=_mean_of_present([p.unallocatable_gpu_fraction for p in samples]),
        used_node_count=_mean([p.used_node_count for p in samples]),
        waiting_task_count=_mean([p.waiting_task_count for p in samples]),
        completed_task_count=_mean([p.completed_task_count for p in samples]),
        fragmentation_rate=_mean_of_present([p.fragmentation_rate for p in samples]),
    )


def _point_metrics_of(world: _World, completed_task_count: int) -> PointMetrics:
    capacity, allocated = world.gpu_totals()
    return PointMetrics(
        unallocatable_gpu_fraction=1.0 - allocated / capacity if capacity > 0 else None,
        used_node_count=float(world.used_node_count()),
        waiting_task_count=float(len(world.pending_instances)),
        completed_task_count=float(completed_task_count),
    )


@dataclass(frozen=True)
class ExperimentMetrics:
    """One run's metrics: the load metrics of the FGD paper
    (unallocatable_gpu_fraction, used_node_count, pending_gpu_request_milli,
    fragmentation_rate), the completion metrics of the Tetris paper (jct_mean,
    jct_median, makespan), and the ones both use (wait_time_mean,
    unplaceable_free). Each field
    is None (or, for unplaceable_free, a resource missing from the dict) when
    its own run had nothing to measure it from (the
    submission-period metrics need at least one create_task; JCT/makespan
    need at least one completion; 待機時間 needs at least one instance that
    started).

    unplaceable_free is GLOSSARY.md's 置けない空き資源の量 per resource: an
    integral over the submission period, so its unit is the resource's own
    amount times seconds (cores·s for cpu, bytes·s for memory), unlike every
    other field here."""

    unallocatable_gpu_fraction: float | None
    used_node_count: float | None
    pending_gpu_request_milli: float | None
    fragmentation_rate: float | None
    wait_time_mean: float | None
    jct_mean: float | None
    jct_median: float | None
    makespan: float | None
    unplaceable_free: dict[str, float]
    point: PointMetrics | None = None


def compute_experiment_metrics(
    transitions: Sequence[Transition],
    fragmentation_rows: Sequence[FragmentationRow],
    submission_point_percent: float | None = None,
) -> ExperimentMetrics:
    """Computes one run's ExperimentMetrics from its transition record and the
    fragmentation time series fragrate wrote for it.

    The metrics are split by which period they cover:
    unallocatable_gpu_fraction, used_node_count, fragmentation_rate and
    pending_gpu_request_milli are time-weighted averages restricted to the
    submission_period (ρ is defined over that period, so the load metrics
    must be too); unplaceable_free covers the same period but is an integral
    rather than an average, because that is how GLOSSARY.md defines it (see
    ExperimentMetrics); JCT and makespan need the full run (they
    are only defined once every Pod has completed); wait_time_mean is a plain
    mean over every instance that was actually placed (an instance never
    placed has no 最初の配置の時刻 to subtract from, so it is excluded — not
    right-censored at the observation window's end the way a nonzero-wait
    *fraction* metric would be; that would mix in a partial, in-progress wait
    and distort this metric's actual-duration average).

    unplaceable_free counts every resource that appears in a task's own
    request (cpu, memory and extended resources such as nvidia.com/gpu), and
    leaves out the "gpu#<number>" per-device keys of the Alibaba-shaped GPU
    adapter.
    """
    window = submission_period(transitions)
    ordered = sorted(transitions, key=lambda t: (parse_time(t.time), t.seq))

    tracked_resources = {
        r
        for tr in ordered
        if tr.task_immutable
        for r in (tr.task_immutable.get("resource_request") or {})
        if not _GPU_RESOURCE_KEY_RE.match(r)
    }

    world = _World()
    gpu_fraction_samples: list[tuple[float, float]] = []
    used_node_samples: list[tuple[float, float]] = []
    unplaceable_samples: dict[str, list[tuple[float, float]]] = {}
    wait_values: list[float] = []
    task_submitted: dict[str, float] = {}
    task_completed: dict[str, float] = {}

    def on_wait(wait: float) -> None:
        wait_values.append(wait)

    submission_point = _SubmissionPoint(submission_point_percent)
    point_samples: list[tuple[int, float, PointMetrics]] = []

    i, n = 0, len(ordered)
    while i < n:
        t_val = parse_time(ordered[i].time)
        j = i
        arrived_here = False
        while j < n and ordered[j].time == ordered[i].time:
            tr = ordered[j]
            if tr.operation == OpCreateTask and tr.state == StateInstanceStatus and tr.task_id not in task_submitted:
                task_submitted[tr.task_id] = t_val
                submission_point.add(tr)
                arrived_here = True
            if tr.operation == OpComplete:
                task_completed[tr.task_id] = t_val
            world.apply(tr, t_val, on_wait=on_wait)
            j += 1

        capacity, allocated = world.gpu_totals()
        if capacity > 0:
            gpu_fraction_samples.append((t_val, 1.0 - allocated / capacity))
        arrived_percent = submission_point.rounded_percent(capacity) if arrived_here else None
        if arrived_percent is not None:
            point_samples.append((arrived_percent, t_val, _point_metrics_of(world, len(task_completed))))
        used_node_samples.append((t_val, float(world.used_node_count())))

        pending_requests = world.pending_task_requests()
        free_sum, free_max = _resource_free_aggregates(world, tracked_resources)
        blocked = _is_fragmentation_blocked(pending_requests, free_sum, free_max)
        for r in tracked_resources:
            unplaceable_samples.setdefault(r, []).append((t_val, free_sum[r] if blocked else 0.0))

        i = j

    unallocatable_gpu_fraction = _time_weighted_average(gpu_fraction_samples, window) if window else None
    used_node_count = _time_weighted_average(used_node_samples, window) if window else None
    # _time_integral, not _time_weighted_average, because GLOSSARY.md defines
    # this one metric as an integral — see _time_integral and
    # ExperimentMetrics for the definition and the unit that follows from it.
    unplaceable_free = (
        {r: total for r in unplaceable_samples if (total := _time_integral(unplaceable_samples[r], window)) is not None} if window else {}
    )

    # A row with no free GPU at all contributes a rate of 0, not no sample: nothing
    # can be fragmented when nothing is free (fragrate's own
    # fragmentation_amount_milli is 0 there too), and dropping the row would instead
    # leave the previous rate standing for that whole stretch of the window (see
    # _time_weighted_average's step function), inflating 断片化率.
    fragmentation_samples = [(parse_time(row.time), _fragmentation_rate(row)) for row in fragmentation_rows]
    fragmentation_rate = _time_weighted_average(fragmentation_samples, window) if window and fragmentation_samples else None
    point = _mean_point(
        [replace(sample, fragmentation_rate=_rate_at(fragmentation_samples, time)) for time, sample in submission_point.pick(point_samples)]
    )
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
        point=point,
    )


# --- the report ---


@dataclass(frozen=True)
class RunMetrics:
    """The metrics of the run of one scheduler in one iteration, in one evaluation environment
    (empty when the record names none)."""

    scheduler: str
    iteration: int
    metrics: ExperimentMetrics
    environment: str = ""


# Each metric: (key, label, the getter off ExperimentMetrics). The key is what the report
# text names a metric by. The resources of unplaceable_free are rows of their own, with the
# key "unplaceable_free:<resource>".
_SCALAR_METRICS: list[tuple[str, str, Callable[[ExperimentMetrics], float | None]]] = [
    ("unallocatable_gpu_fraction", "割り当てられないGPUの割合", lambda m: m.unallocatable_gpu_fraction),
    ("used_node_count", "使われたノードの数", lambda m: m.used_node_count),
    ("pending_gpu_request_milli", "待機しているPodのGPUの要求の合計(milli)", lambda m: m.pending_gpu_request_milli),
    ("fragmentation_rate", "断片化率", lambda m: m.fragmentation_rate),
    ("jct_mean", "JCTの平均(秒)", lambda m: m.jct_mean),
    ("jct_median", "JCTの中央値(秒)", lambda m: m.jct_median),
    ("makespan", "makespan(秒)", lambda m: m.makespan),
    ("wait_time_mean", "待機時間(秒)", lambda m: m.wait_time_mean),
]

_POINT_METRICS: list[tuple[str, str, Callable[[ExperimentMetrics], float | None]]] = [
    (
        "point_unallocatable_gpu_fraction",
        "投入量 {percent}% の時点の割り当てられないGPUの割合",
        lambda m: m.point.unallocatable_gpu_fraction if m.point else None,
    ),
    ("point_used_node_count", "投入量 {percent}% の時点の使われたノードの数", lambda m: m.point.used_node_count if m.point else None),
    ("point_waiting_task_count", "投入量 {percent}% の時点の待っているタスクの数", lambda m: m.point.waiting_task_count if m.point else None),
    ("point_fragmentation_rate", "投入量 {percent}% の時点の断片化率", lambda m: m.point.fragmentation_rate if m.point else None),
    (
        "point_completed_task_count",
        "投入量 {percent}% の時点までに完了したタスクの数",
        lambda m: m.point.completed_task_count if m.point else None,
    ),
]

_UNPLACEABLE_FREE = "unplaceable_free"


@dataclass(frozen=True)
class MetricRow:
    key: str
    label: str
    value_of: Callable[[ExperimentMetrics], float | None]

    @property
    def origin_key(self) -> str:
        return self.key.split(":")[0]


def _metric_rows(runs: Sequence[RunMetrics], submission_point_percent: float | None) -> list[MetricRow]:
    rows = []
    if submission_point_percent is not None:
        rows += [MetricRow(key, label.format(percent=f"{submission_point_percent:g}"), getter) for key, label, getter in _POINT_METRICS]
    rows += [MetricRow(key, label, getter) for key, label, getter in _SCALAR_METRICS]
    resources = sorted({r for run in runs for r in run.metrics.unplaceable_free})
    rows += [
        MetricRow(f"{_UNPLACEABLE_FREE}:{r}", f"置けない空き資源の量:{r}(資源の量×秒)", lambda m, r=r: m.unplaceable_free.get(r))
        for r in resources
    ]
    return rows


@dataclass(frozen=True)
class Comparison:
    """The difference of one metric between two schedulers (left minus right), either a
    claim written before the runs or only the direction the report reads it in."""

    id: str
    metric: str
    left: str
    right: str
    claim: str


@dataclass(frozen=True)
class TieBreakPair:
    """A scheduler that splits ties by name and the one that splits them at random."""

    name_order: str
    random: str


@dataclass(frozen=True)
class TieBreakSection:
    """The table of how much worse each scheduler gets when it splits ties at random."""

    intro: str
    metric: str
    pairs: tuple[TieBreakPair, ...]


@dataclass(frozen=True)
class ReportText:
    """The text of a report that belongs to the experiment, not to the aggregation."""

    title: str
    metric_origins: dict[str, str]
    comparisons_intro: str
    comparisons: tuple[Comparison, ...]
    comparisons_note: str
    limitations: tuple[str, ...]
    submission_point_percent: float | None = None
    metrics: tuple[str, ...] | None = None
    tie_break: TieBreakSection | None = None

    @classmethod
    def neutral(cls) -> ReportText:
        return cls("記録の集計", {}, "", (), "", ())


def _is_scalar_metric_key(key: str) -> bool:
    return any(key == k for k, _, _ in [*_SCALAR_METRICS, *_POINT_METRICS])


def _is_origin_key(key: str) -> bool:
    """Whether key names a metric an origin can be given for: a scalar one, or
    "unplaceable_free" for all of its resources at once (the table looks the origin up by
    that name, see MetricRow.origin_key)."""
    return key == _UNPLACEABLE_FREE or _is_scalar_metric_key(key)


def _unplaceable_free_resource(key: str) -> str | None:
    """The resource of a key "unplaceable_free:<resource>", or None for any other key."""
    prefix = f"{_UNPLACEABLE_FREE}:"
    if not key.startswith(prefix):
        return None
    return key.removeprefix(prefix) or None


def _is_comparison_metric_key(key: str) -> bool:
    """Whether key names a metric a comparison can use: a scalar one, or one resource
    of unplaceable_free ("unplaceable_free:<resource>"), as a row of the report does."""
    return _is_scalar_metric_key(key) or _unplaceable_free_resource(key) is not None


def _text_field(obj: dict, name: str, where: str) -> str:
    value = obj.get(name)
    if not isinstance(value, str):
        raise ValueError(f"{where} needs {name!r} as a string")  # noqa: TRY004
    return value


def _parse_tie_break(doc: object) -> TieBreakSection:
    if not isinstance(doc, dict):
        raise ValueError("'tie_break' is not an object")  # noqa: TRY004
    intro = doc.get("intro", "")
    if not isinstance(intro, str):
        raise ValueError("'tie_break.intro' is not a string")  # noqa: TRY004
    metric = _text_field(doc, "metric", "'tie_break'")
    if not _is_comparison_metric_key(metric):
        raise ValueError(f"not a metric of the report: {metric}")
    pairs = doc.get("pairs")
    if not isinstance(pairs, list) or not all(isinstance(pair, dict) for pair in pairs):
        raise ValueError("'tie_break.pairs' is not a list of objects")
    return TieBreakSection(
        intro=intro,
        metric=metric,
        pairs=tuple(TieBreakPair(*(_text_field(pair, name, "a tie_break pair") for name in ("name_order", "random"))) for pair in pairs),
    )


def parse_report_text(text: str) -> ReportText:
    """Parses the JSON text of a report: {"title", "metric_origins", "comparisons":
    {"intro", "items": [{"id", "metric", "left", "right", "claim"}], "note"}, "limitations",
    "submission_point_percent", "metrics", "tie_break": {"intro", "metric", "pairs": [{"name_order", "random"}]}}.
    Only the title is required. Raises ValueError for anything else the report cannot use."""
    doc = json.loads(text)
    if not isinstance(doc, dict):
        raise ValueError("the report text is not a JSON object")  # noqa: TRY004
    title = _text_field(doc, "title", "the report text")
    origins = doc.get("metric_origins", {})
    if not isinstance(origins, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in origins.items()):
        raise ValueError("'metric_origins' is not an object of strings")
    if "predictions" in doc:
        raise ValueError("'predictions' was renamed to 'comparisons'")
    comparisons_doc = doc.get("comparisons", {})
    if not isinstance(comparisons_doc, dict):
        raise ValueError("'comparisons' is not an object")  # noqa: TRY004
    items = comparisons_doc.get("items", [])
    if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
        raise ValueError("'comparisons.items' is not a list of objects")
    comparisons = tuple(
        Comparison(*(_text_field(item, name, "a comparison") for name in ("id", "metric", "left", "right", "claim"))) for item in items
    )
    for name in ("intro", "note"):
        if not isinstance(comparisons_doc.get(name, ""), str):
            raise ValueError(f"'comparisons.{name}' is not a string")  # noqa: TRY004
    percent = doc.get("submission_point_percent")
    if percent is not None and (
        isinstance(percent, bool) or not isinstance(percent, int | float) or not math.isfinite(percent) or percent <= 0
    ):
        raise ValueError("'submission_point_percent' is not a positive finite number")
    listed = doc.get("metrics")
    if listed is not None and (not isinstance(listed, list) or not all(isinstance(item, str) for item in listed)):
        raise ValueError("'metrics' is not a list of strings")
    unknown = (
        [m for m in origins if not _is_origin_key(m)]
        + [p.metric for p in comparisons if not _is_comparison_metric_key(p.metric)]
        + [m for m in listed or [] if not _is_origin_key(m)]
    )
    if unknown:
        raise ValueError(f"not a metric of the report: {', '.join(sorted(set(unknown)))}")
    limitations = doc.get("limitations", [])
    if not isinstance(limitations, list) or not all(isinstance(item, str) for item in limitations):
        raise ValueError("'limitations' is not a list of strings")
    tie_break_doc = doc.get("tie_break")
    tie_break = None if tie_break_doc is None else _parse_tie_break(tie_break_doc)
    return ReportText(
        title=title,
        metric_origins=dict(origins),
        comparisons_intro=comparisons_doc.get("intro", ""),
        comparisons=comparisons,
        comparisons_note=comparisons_doc.get("note", ""),
        limitations=tuple(limitations),
        submission_point_percent=percent,
        metrics=None if listed is None else tuple(listed),
        tie_break=tie_break,
    )


def _by_environment(runs: Sequence[RunMetrics]) -> dict[str, dict[str, dict[int, ExperimentMetrics]]]:
    by_environment: dict[str, dict[str, dict[int, ExperimentMetrics]]] = {}
    for run in runs:
        by_environment.setdefault(run.environment, {}).setdefault(run.scheduler, {})[run.iteration] = run.metrics
    return dict(sorted(by_environment.items()))


def _difference(row: MetricRow, left: dict[int, ExperimentMetrics], right: dict[int, ExperimentMetrics], *, seed: int) -> DiffResult | None:
    """The difference of a metric, left minus right, over the iterations both schedulers
    have: the difference itself for one iteration, a bootstrap confidence interval for more.
    None when no such iteration measured the metric in both."""
    diffs = []
    for iteration in sorted(left.keys() & right.keys()):
        a, b = row.value_of(left[iteration]), row.value_of(right[iteration])
        if a is not None and b is not None:
            diffs.append(a - b)
    return bootstrap_diff(diffs, seed=seed) if diffs else None


def _render_metrics_table(runs: Sequence[RunMetrics], rows: Sequence[MetricRow], text: ReportText) -> list[str]:
    several = len({run.environment for run in runs}) > 1
    heading = " | ".join((f"{run.environment} " if several else "") + f"{run.scheduler} #{run.iteration}" for run in runs)
    lines = ["## 指標", "", f"| 指標 | 出どころ | {heading} |", "| --- | --- " + "| --- " * len(runs) + "|"]
    for row in rows:
        origin = text.metric_origins.get(row.origin_key, "-")
        values = " | ".join(_format_optional(row.value_of(run.metrics)) for run in runs)
        lines.append(f"| {row.label} | {origin} | {values} |")
    lines.append("")
    return lines


def _render_differences(runs: Sequence[RunMetrics], rows: Sequence[MetricRow], *, seed: int) -> list[str]:
    by_environment = _by_environment(runs)
    several = len(by_environment) > 1
    lines = ["## スケジューラの間の差", ""]
    if all(len(by_scheduler) < 2 for by_scheduler in by_environment.values()):
        return [*lines, "スケジューラが1つだけなので、差は求められない。", ""]
    lines += [
        (
            "差は、同じ反復の番号の指標どうしの差（前のスケジューラ − 後のスケジューラ）から求める。"
            "両方にある反復が1つなら差そのもの、2つ以上ならブートストラップの95%信頼区間を示す。"
        ),
        "",
    ]
    for environment, by_scheduler in by_environment.items():
        for left, right in itertools.combinations(sorted(by_scheduler), 2):
            lines += [f"### {environment + ': ' if several else ''}{left} − {right}", "", "| 指標 | 差 |", "| --- | --- |"]
            for row in rows:
                diff = _difference(row, by_scheduler[left], by_scheduler[right], seed=seed)
                lines.append(f"| {row.label} | {_format_diff(diff) if diff else 'n/a'} |")
            lines.append("")
    return lines


def _diff_direction(diff: DiffResult, left: str, right: str) -> str:
    """Which scheduler's value is smaller, from the sign of diff (left minus right).

    diff.raw (the plain difference of one iteration) and diff.ci (the bootstrap interval
    of several) both decide it. An interval decides only when both ends have the same
    sign; one that spans zero is "no difference".
    """
    if diff.raw is not None:
        value = diff.raw
    elif diff.ci[0] > 0:
        value = diff.ci[0]
    elif diff.ci[1] < 0:
        value = diff.ci[1]
    else:
        value = 0.0
    if value < 0:
        return f"{left}の方が小さい"
    if value > 0:
        return f"{right}の方が小さい"
    return "差が無い"


def _missing_row_reason(metric: str) -> str:
    if any(metric == key for key, _, _ in _POINT_METRICS):
        return "報告の文章に submission_point_percent が無いので、この指標は求めていない"
    return f"{_unplaceable_free_resource(metric)} がどの記録にも無い"


def _render_comparisons(runs: Sequence[RunMetrics], rows: Sequence[MetricRow], text: ReportText, *, seed: int) -> list[str]:
    by_environment = _by_environment(runs)
    several = len(by_environment) > 1
    row_by_key = {row.key: row for row in rows}
    lines = ["## 比べる向きと予測", ""]
    if text.comparisons_intro:
        lines += [text.comparisons_intro, ""]
    for comparison in text.comparisons:
        row = row_by_key.get(comparison.metric)
        for environment, by_scheduler in by_environment.items():
            label = f"{comparison.id}（{environment}）" if several else comparison.id
            missing = [name for name in (comparison.left, comparison.right) if name not in by_scheduler]
            if missing:
                lines.append(f"- {label}: {comparison.claim} — n/a（{', '.join(missing)} の記録が無い）")
                continue
            if row is None:
                lines.append(f"- {label}: {comparison.claim} — n/a（{_missing_row_reason(comparison.metric)}）")
                continue
            diff = _difference(row, by_scheduler[comparison.left], by_scheduler[comparison.right], seed=seed)
            if diff is None:
                lines.append(f"- {label}: {comparison.claim} — n/a（この指標が、どちらかのスケジューラの反復で求まらなかった）")
            else:
                direction = _diff_direction(diff, comparison.left, comparison.right)
                lines.append(f"- {label}: {comparison.claim} — 差 {_format_diff(diff)}（{direction}）")
    lines.append("")
    if text.comparisons_note:
        lines += [text.comparisons_note, ""]
    return lines


def _read_tie_rates(
    tie_rate_dir: str | None, runs: Sequence[RunMetrics], section: TieBreakSection | None
) -> dict[tuple[str, str], float] | None:
    """The tie rate of each name-order scheduler of the section in each environment that has a file for it; None if a file cannot be read."""
    rates: dict[tuple[str, str], float] = {}
    if tie_rate_dir is None or section is None:
        return rates
    if not Path(tie_rate_dir).is_dir():
        print(f"error: the tie rate folder {tie_rate_dir} is not a folder", file=sys.stderr)
        return None
    for environment in sorted({run.environment for run in runs}):
        for pair in section.pairs:
            path = Path(tie_rate_dir) / environment / f"{pair.name_order}.csv"
            if not path.exists():
                continue
            try:
                rate = float(next(csv.DictReader(io.StringIO(path.read_text(encoding="utf-8"))))["tie_rate"])
            except (OSError, UnicodeDecodeError, StopIteration, KeyError, TypeError, ValueError) as e:
                print(f"error: failed to read the tie rate from {path}: {e!r}", file=sys.stderr)
                return None
            if not 0 <= rate <= 1:
                print(f"error: the tie rate in {path} is not between 0 and 1: {rate}", file=sys.stderr)
                return None
            rates[(environment, pair.name_order)] = rate
    return rates


@dataclass(frozen=True)
class RankSummary:
    """Where a scheduler's choices stood in the name order of the nodes each Pod fitted on, 0 for the first and 1 for the last.
    The median and the mean are None for a scheduler that placed nothing."""

    placements: int
    median: float | None
    mean: float | None


def _parse_rank_row(row: dict[str, str]) -> RankSummary:
    placements = int(row["placements"])
    median, mean = row["median_rank"], row["mean_rank"]
    if placements == 0 and not median and not mean:
        return RankSummary(0, None, None)
    values = (float(median), float(mean))
    if not all(0 <= value <= 1 for value in values):
        raise ValueError(f"a rank is not between 0 and 1: median {median}, mean {mean}")
    return RankSummary(placements, *values)


def _read_ranks(rank_dir: str | None, runs: Sequence[RunMetrics]) -> dict[tuple[str, str], RankSummary] | None:
    """The rank summary of each scheduler in each environment that has a file for it; None if a file cannot be read."""
    ranks: dict[tuple[str, str], RankSummary] = {}
    if rank_dir is None:
        return ranks
    if not Path(rank_dir).is_dir():
        print(f"error: the rank folder {rank_dir} is not a folder", file=sys.stderr)
        return None
    for run in runs:
        key = (run.environment, run.scheduler)
        path = Path(rank_dir) / run.environment / f"{run.scheduler}.csv"
        if key in ranks or not path.exists():
            continue
        try:
            ranks[key] = _parse_rank_row(next(csv.DictReader(io.StringIO(path.read_text(encoding="utf-8")))))
        except (OSError, UnicodeDecodeError, StopIteration, KeyError, TypeError, ValueError) as e:
            print(f"error: failed to read the ranks from {path}: {e!r}", file=sys.stderr)
            return None
    return ranks


def _render_ranks(runs: Sequence[RunMetrics], ranks: dict[tuple[str, str], RankSummary]) -> list[str]:
    lines = ["## 名前の順の順位", "", "選んだノードが、そのPodが置けたノードを名前の順に並べたときのどこにあったか（0が先頭、1が最後）。", ""]
    by_environment = _by_environment(runs)
    for environment, by_scheduler in by_environment.items():
        if len(by_environment) > 1:
            lines += [f"### {environment}", ""]
        lines += ["| スケジューラ | 配置の数 | 順位の中央値 | 順位の平均 |", "| --- | --- | --- | --- |"]
        for scheduler in sorted(by_scheduler):
            rank = ranks.get((environment, scheduler))
            if rank is not None:
                median = "" if rank.median is None else _format_optional(rank.median)
                mean = "" if rank.mean is None else _format_optional(rank.mean)
                lines.append(f"| {scheduler} | {rank.placements} | {median} | {mean} |")
        lines.append("")
    return lines


@dataclass(frozen=True)
class RecordMatch:
    """How many records of one scheduler were compared between two environments and how many matched, with the first mismatch."""

    compared: int
    matched: int
    first_mismatch: str


def _parse_record_match(doc: object) -> dict[str, RecordMatch]:
    if not isinstance(doc, dict):
        raise TypeError("the top level is not an object of schedulers")
    matches = {}
    for name, v in doc.items():
        match = RecordMatch(v["compared"], v["matched"], v["first_mismatch"])
        if not (isinstance(match.compared, int) and isinstance(match.matched, int) and isinstance(match.first_mismatch, str)):
            raise TypeError(f"{name}: compared and matched must be integers and first_mismatch a string")
        if not 0 <= match.matched <= match.compared:
            raise ValueError(f"{name}: matched {match.matched} is not between 0 and compared {match.compared}")
        if match.matched < match.compared and not match.first_mismatch:
            raise ValueError(f"{name}: some records did not match but first_mismatch is empty")
        matches[name] = match
    return matches


def _read_record_match(path: str | None) -> dict[str, RecordMatch] | None:
    """The match of each scheduler's records, from the JSON file of --record-match; None if it cannot be used."""
    if path is None:
        return {}
    try:
        return _parse_record_match(json.loads(Path(path).read_text(encoding="utf-8")))
    except (OSError, UnicodeDecodeError, ValueError, KeyError, TypeError) as e:
        print(f"error: failed to read the record match from {path}: {e!r}", file=sys.stderr)
        return None


def _render_record_match(matches: dict[str, RecordMatch]) -> list[str]:
    lines = ["## 記録の一致", "", "| スケジューラ | 比べた記録の数 | 一致した記録の数 | 最初の食い違い |", "| --- | --- | --- | --- |"]
    for scheduler in sorted(matches):
        match = matches[scheduler]
        lines.append(f"| {scheduler} | {match.compared} | {match.matched} | {match.first_mismatch or 'なし'} |")
    return [*lines, ""]


def _mean_over_iterations(row: MetricRow, by_iteration: dict[int, ExperimentMetrics]) -> float | None:
    return _mean_of_present([row.value_of(metrics) for metrics in by_iteration.values()])


def _render_tie_break(
    runs: Sequence[RunMetrics], rows: Sequence[MetricRow], section: TieBreakSection, *, seed: int, tie_rates: dict[tuple[str, str], float]
) -> list[str]:
    lines = ["## 同点を乱数で割ったときの悪化", ""]
    if section.intro:
        lines += [section.intro, ""]
    row = next((row for row in rows if row.key == section.metric), None)
    if row is None:
        return [*lines, f"n/a（{_missing_row_reason(section.metric)}）", ""]
    by_environment = _by_environment(runs)
    for environment, by_scheduler in by_environment.items():
        if len(by_environment) > 1:
            lines += [f"### {environment}", ""]
        lines += ["| スケジューラ | 名前順 | 乱数 | 悪化の幅 | 同点の割合 |", "| --- | --- | --- | --- | --- |"]
        for pair in section.pairs:
            name_order, random = by_scheduler.get(pair.name_order, {}), by_scheduler.get(pair.random, {})
            diff = _difference(row, random, name_order, seed=seed)
            tie_rate = tie_rates.get((environment, pair.name_order))
            cells = [
                pair.name_order,
                _format_optional(_mean_over_iterations(row, name_order)),
                _format_optional(_mean_over_iterations(row, random)),
                _format_diff(diff) if diff else "n/a",
                "" if tie_rate is None else _format_optional(tie_rate),
            ]
            lines.append(f"| {' | '.join(cells)} |")
        lines.append("")
    return lines


def _rank_to_data(rank: RankSummary | None) -> dict | None:
    return None if rank is None else {"placements": rank.placements, "median": rank.median, "mean": rank.mean}


SEED_RESULT_FILE_NAME = "seed-result.json"
SEED_RESULT_FORMAT = "seed-result/1"


def build_seed_result(
    runs: Sequence[RunMetrics],
    text: ReportText,
    seeds: set[str],
    *,
    tie_rates: dict[tuple[str, str], float],
    ranks: dict[tuple[str, str], RankSummary],
    record_match: dict[str, RecordMatch],
) -> dict:
    """The result of one seed as plain data: the seed the records were run with (None if they name more than one), and, for each
    scheduler in each environment, its metrics averaged over the iterations, its tie rate and its ranks (None where there are none)."""
    rows = [row for row in _metric_rows(runs, text.submission_point_percent) if text.metrics is None or row.origin_key in text.metrics]
    environments: dict[str, dict[str, dict]] = {}
    for environment, by_scheduler in _by_environment(runs).items():
        environments[environment] = {
            scheduler: {
                "metrics": {row.key: _mean_over_iterations(row, by_iteration) for row in rows},
                "tie_rate": tie_rates.get((environment, scheduler)),
                "rank": _rank_to_data(ranks.get((environment, scheduler))),
            }
            for scheduler, by_iteration in sorted(by_scheduler.items())
        }
    result = {"format": SEED_RESULT_FORMAT, "seed": next(iter(seeds)) if len(seeds) == 1 else None, "environments": environments}
    if text.tie_break is not None:
        result["tie_break"] = _tie_break_to_data(runs, rows, text.tie_break)
    result["record_match"] = {
        name: {"compared": m.compared, "matched": m.matched, "first_mismatch": m.first_mismatch} for name, m in sorted(record_match.items())
    }
    return result


def _tie_break_to_data(runs: Sequence[RunMetrics], rows: Sequence[MetricRow], section: TieBreakSection) -> dict:
    """For each pair, in each environment, the metric of the name-order scheduler and of the random one and how much worse the
    random one is, each averaged over the iterations (None where a scheduler has no record or the metric was not measured)."""
    row = next((row for row in rows if row.key == section.metric), None)
    by_environment = _by_environment(runs)
    pairs = []
    for pair in section.pairs:
        environments = {}
        for environment, by_scheduler in by_environment.items():
            name_order = _mean_over_iterations(row, by_scheduler.get(pair.name_order, {})) if row else None
            random = _mean_over_iterations(row, by_scheduler.get(pair.random, {})) if row else None
            harm = None if name_order is None or random is None else random - name_order
            environments[environment] = {"name_order": name_order, "random": random, "harm": harm}
        pairs.append({"name_order": pair.name_order, "random": pair.random, "environments": environments})
    return {"metric": section.metric, "pairs": pairs}


def render_report(
    runs: Sequence[RunMetrics],
    text: ReportText,
    *,
    seed: int,
    machine: str = "",
    tie_rates: dict[tuple[str, str], float] | None = None,
    ranks: dict[tuple[str, str], RankSummary] | None = None,
    record_match: dict[str, RecordMatch] | None = None,
) -> str:
    """Renders the report of runs, in any number of schedulers and iterations: every run's
    metrics, the difference between each pair of schedulers, and the comparisons and
    limitations the experiment wrote."""
    ordered = sorted(runs, key=lambda run: (run.environment, run.scheduler, run.iteration))
    rows = _metric_rows(ordered, text.submission_point_percent)
    shown = [row for row in rows if text.metrics is None or row.origin_key in text.metrics]
    lines = [f"# {text.title}", ""]
    if machine:
        longest_run = max((len(run) for run in re.findall(r"`+", machine)), default=0)
        fence = "`" * max(3, longest_run + 1)
        lines += ["## 流した計算機", "", f"{fence}text", machine.rstrip("\n"), fence, ""]
    lines += _render_metrics_table(ordered, shown, text)
    lines += _render_differences(ordered, shown, seed=seed)
    if text.tie_break:
        lines += _render_tie_break(ordered, rows, text.tie_break, seed=seed, tie_rates=tie_rates or {})
    if ranks:
        lines += _render_ranks(ordered, ranks)
    if record_match:
        lines += _render_record_match(record_match)
    if text.comparisons:
        lines += _render_comparisons(ordered, rows, text, seed=seed)
    if text.limitations:
        lines += ["## 結果の限界", "", *(f"- {item}" for item in text.limitations), ""]
    return "\n".join(lines)


if __name__ == "__main__":
    main()
