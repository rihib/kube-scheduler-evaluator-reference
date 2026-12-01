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
import itertools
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
    # interrupted mid-line (units/U04.md "着手時に決めること"). That line is dropped;
    # callers should exclude a truncated record instead of treating its cut-off
    # point as a genuine end of observation.
    truncated: bool = False


def _parsed_resources(raw: dict[str, str] | None) -> dict[str, float]:
    return {k: parse_quantity(v) for k, v in (raw or {}).items()}


_GPU_RESOURCE_KEY_RE = re.compile(r"^gpu#\d+$")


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
    instance ever created each time a caller asks (round1 review,
    correctness/performance Must): at openb's scale (U08) a full scan of
    `instance_status` — which only ever grows, to the trace's total Pod count,
    and never shrinks — on every one of ~15,000+ time points made
    compute_experiment_metrics' replay loop O(time points x Pods), too slow
    to finish; the same loop also rescanned every node's resources from
    scratch each time point.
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
        # _node_instance_count is exact integer bookkeeping (round1 review,
        # correctness Must): _used_node_count used to sum node_allocated's
        # float amounts and test for > 0, but release's float subtraction
        # (aggregate.py's own add/subtract of parsed quantities) leaves a
        # nonzero residue on about a quarter of openb's Pods (whose cpu_milli
        # is not a multiple of a power of two), which this bookkeeping is
        # immune to because it counts *instances*, not resource amounts.
        self._node_instance_count: dict[str, int] = {}
        self._used_node_count = 0

    def apply(self, tr: Transition, time_val: float, on_wait=None) -> None:
        # Dispatches on operation name (round1 review, maintainability IMO: the
        # previous single if/elif chain over both operation and state exceeded the
        # project's cyclomatic-complexity threshold). Each handler still checks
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
        OpDelete: _apply_delete,
        OpRelease: _apply_release,
    }

    def gpu_totals(self) -> tuple[float, float]:
        """The cluster's total GPU capacity and allocated amount, maintained
        incrementally (O(1)) rather than rescanned from every node, for
        割り当てられないGPUの割合."""
        return self._gpu_capacity_total, self._gpu_allocated_total

    def used_node_count(self) -> int:
        """使われたノードの数: ノードのうち、割り当てのあるPodが1つ以上あるもの
        (decisions.md「集計と報告」), maintained incrementally (O(1))."""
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
        pending_instances set (round1 review, performance Must) instead of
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


def _is_fragmentation_blocked(pending_requests: Sequence[dict[str, float]], free_sum: dict[str, float], free_max: dict[str, float]) -> bool:
    """True if some pending task's request fits the cluster's aggregate free
    resources but fits no single node (experiment.md 3.4's 置けない空き資源の量).

    Takes the caller's own pending_requests (world.pending_task_requests())
    rather than world itself, so a caller that already computed it once this
    time point (e.g. to derive which resources even need checking) does not
    pay for a second pass over the live pending set.

    Checks each required resource's own max independently rather than scanning
    every node to find one that satisfies all of a task's resources at once
    (round1 review, Critical — see _resource_free_aggregates). This can miss a
    real fragmentation case where every resource individually has *some* node
    with enough of it, but no *single* node has enough of all of them
    together; it never reports fragmentation that is not real, because a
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


def _mean(values: list[float]) -> float:
    return sum(values) / len(values)


def _format_diff(diff: DiffResult) -> str:
    if diff.raw is not None:
        return f"{diff.raw:.4f}"
    return f"[{diff.ci[0]:.4f}, {diff.ci[1]:.4f}]"


def _format_optional(value: float | None, digits: int = 4) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}"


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
        "where each metric comes from, the predictions and the limitations. Without it, the report has "
        "a neutral title and neither predictions nor limitations.",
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
        print(f"warning: skipped {transitionless_count} record(s) with no transitions (遷移が無い) under {records_dir}", file=sys.stderr)
    return complete


def _find_duplicate_run(records: list[tuple[Path, RunRecord]]) -> str | None:
    """A description of two records of the same scheduler and iteration, or None."""
    seen: dict[tuple[str, int], Path] = {}
    for path, r in records:
        key = (r.header.scheduler_profile, r.header.iteration)
        if key in seen:
            return f"{seen[key]} and {path} are both iteration {key[1]} of scheduler {key[0]}"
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


def _read_report_text(path: str | None) -> ReportText | None:
    if path is None:
        return ReportText.neutral()
    try:
        return parse_report_text(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        print(f"error: failed to read the report text from {path}: {e}", file=sys.stderr)
        return None


def run(
    argv: list[str],
    *,
    read_record_texts: Callable[[Path], Sequence[tuple[Path, str]]] | None = None,
    writer_factory: Callable[[Path], object] = FileReportWriter,
) -> int:
    """The report command: reads every record under --records-dir and writes the report
    under --output-dir, for any number of schedulers and iterations.

    read_record_texts and writer_factory are injected so tests can pass Fakes; the
    defaults are the real file-based adapters. read_record_texts is deliberately thin (it
    only returns each file's path and raw text) because parsing (parse_record) is this
    module's own logic and always runs for real, never behind a Fake. The path travels
    with the text so a parse failure can say which file it came from.
    """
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
        print("warning: --fragmentation-dir not given; fragmentation_rate and pending_gpu_request_milli will be n/a", file=sys.stderr)

    runs = []
    for path, r in records:
        rows: list[FragmentationRow] = []
        if args.fragmentation_dir:
            read = _read_fragmentation_rows(Path(args.fragmentation_dir) / f"{path.stem}.csv")
            if read is None:
                return 1
            rows = read
        runs.append(RunMetrics(r.header.scheduler_profile, r.header.iteration, compute_experiment_metrics(r.transitions, rows)))

    writer = writer_factory(Path(args.output_dir))
    try:
        writer.write_text("report.md", render_report(runs, report_text, seed=args.seed))
    except OSError as e:
        # Only a failure to write the files themselves is reported as "the report command
        # failed": a bug inside metrics computation propagates and crashes instead of being
        # relabeled as an output-directory problem with no traceback.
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


def _time_integral(samples: Sequence[tuple[float, float]], window: tuple[float, float]) -> float | None:
    """Integrates a step function over window: samples is a set of (time,
    value) points, each value holding from its own time until the next
    sample's time (and the last sample's value holding through window's end).
    The result's unit is the value's unit times seconds. None when samples is
    empty or window is empty (end <= start).

    Separate from _time_weighted_average because the two metrics' own
    definitions differ in exactly this way (round3 review, correctness Must):
    GLOSSARY.md defines 置けない空き資源の量 as an integral ("資源ごとの空きの
    合計を時間で積分した量"), while spec.md decision 11's load metrics are
    averages over the submission period.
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


def compute_experiment_metrics(
    transitions: Sequence[Transition],
    fragmentation_rows: Sequence[FragmentationRow],
) -> ExperimentMetrics:
    """Computes one run's ExperimentMetrics (spec.md decision 12) from its
    transition record and fragrate's fragmentation time series.

    spec.md decision 11 splits the metrics by which period they cover:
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

    unplaceable_free never gets a GPU entry (round1 review, correctness
    Must): a pending task's own request (task_immutable.resource_request,
    read off a Pod's container resources) never carries a GPU share at all —
    decisions.md's annotation-based GPU-sharing scheme only ever puts it on
    the Pod template's own annotations — so a GPU resource's "blocked" state
    would really be CPU/memory's blocked state relabeled with a GPU's name.
    Restricting the resources checked here to the ones that appear in some
    task's own request (tracked_resources below: always cpu/memory, never
    gpu#N) keeps that mislabeling from happening, and also keeps this loop
    from rescanning every GPU-indexed resource on every node for a check that
    resource could never fail (see the "結果の限界" this report writes).
    """
    window = submission_period(transitions)
    ordered = sorted(transitions, key=lambda t: (parse_time(t.time), t.seq))

    # The resources 置けない空き資源の量 is reported for, fixed for the whole
    # run rather than read off whichever Pods happen to be pending at one time
    # point (round2 review, correctness Must): _time_weighted_average treats
    # each sample's value as holding until the next sample, so a time point
    # that adds no sample at all leaves the previous "blocked" amount standing
    # for the rest of the window — the exact opposite of what a resolved
    # blockage means — and a run whose Pods are never observed waiting would
    # produce no rows for this metric at all.
    #
    # Taken off every task's own request (task_immutable.resource_request,
    # always cpu/memory, never a gpu#N key), with any gpu#N key filtered out
    # explicitly to keep this function's "unplaceable_free never gets a GPU
    # entry" promise (see its docstring) true of the code and not just of the
    # data.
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

        capacity, allocated = world.gpu_totals()
        if capacity > 0:
            gpu_fraction_samples.append((t_val, 1.0 - allocated / capacity))
        used_node_samples.append((t_val, float(world.used_node_count())))

        # Only tracked_resources are checked for "blocked": both correctness (a
        # GPU resource must never appear in unplaceable_free) and performance
        # (this is a much smaller set than world.resource_names(), which
        # includes every GPU-indexed capacity entry every node carries). Every
        # time point samples every one of them, 0 when nothing is blocked right
        # now, so that the average is of the whole window and not of the
        # moments that happened to have a pending Pod (see tracked_resources).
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

    # A row with no free GPU at all contributes a rate of 0, not no sample
    # (round2 review, correctness Must): nothing can be fragmented when
    # nothing is free (fragrate's own fragmentation_amount_milli is 0 there
    # too), and dropping the row would instead leave the previous rate
    # standing for that whole stretch of the window — see
    # _time_weighted_average's step function — inflating 断片化率, U07's
    # central metric.
    fragmentation_samples = [
        (
            parse_time(row.time),
            row.fragmentation_amount_milli / row.gpu_free_milli if row.gpu_free_milli > 0 else 0.0,
        )
        for row in fragmentation_rows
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


# --- the report ---


@dataclass(frozen=True)
class RunMetrics:
    """The metrics of the run of one scheduler in one iteration."""

    scheduler: str
    iteration: int
    metrics: ExperimentMetrics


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

_UNPLACEABLE_FREE = "unplaceable_free"


@dataclass(frozen=True)
class MetricRow:
    key: str
    label: str
    value_of: Callable[[ExperimentMetrics], float | None]

    @property
    def origin_key(self) -> str:
        return self.key.split(":")[0]


def _metric_rows(runs: Sequence[RunMetrics]) -> list[MetricRow]:
    rows = [MetricRow(key, label, getter) for key, label, getter in _SCALAR_METRICS]
    resources = sorted({r for run in runs for r in run.metrics.unplaceable_free})
    rows += [
        MetricRow(f"{_UNPLACEABLE_FREE}:{r}", f"置けない空き資源の量:{r}(資源の量×秒)", lambda m, r=r: m.unplaceable_free.get(r))
        for r in resources
    ]
    return rows


@dataclass(frozen=True)
class Prediction:
    """A claim written before the runs, about the difference of one metric between two
    schedulers (left minus right)."""

    id: str
    metric: str
    left: str
    right: str
    claim: str


@dataclass(frozen=True)
class ReportText:
    """The text of a report that belongs to the experiment, not to the aggregation."""

    title: str
    metric_origins: dict[str, str]
    predictions_intro: str
    predictions: tuple[Prediction, ...]
    predictions_note: str
    limitations: tuple[str, ...]

    @classmethod
    def neutral(cls) -> ReportText:
        return cls("記録の集計", {}, "", (), "", ())


def _text_field(obj: dict, name: str, where: str) -> str:
    value = obj.get(name)
    if not isinstance(value, str):
        raise ValueError(f"{where} needs {name!r} as a string")  # noqa: TRY004
    return value


def parse_report_text(text: str) -> ReportText:
    """Parses the JSON text of a report: {"title", "metric_origins", "predictions":
    {"intro", "items": [{"id", "metric", "left", "right", "claim"}], "note"}, "limitations"}.
    Only the title is required. Raises ValueError for anything else the report cannot use."""
    doc = json.loads(text)
    if not isinstance(doc, dict):
        raise ValueError("the report text is not a JSON object")  # noqa: TRY004
    title = _text_field(doc, "title", "the report text")
    origins = doc.get("metric_origins", {})
    if not isinstance(origins, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in origins.items()):
        raise ValueError("'metric_origins' is not an object of strings")
    predictions_doc = doc.get("predictions", {})
    if not isinstance(predictions_doc, dict):
        raise ValueError("'predictions' is not an object")  # noqa: TRY004
    items = predictions_doc.get("items", [])
    if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
        raise ValueError("'predictions.items' is not a list of objects")
    predictions = tuple(
        Prediction(*(_text_field(item, name, "a prediction") for name in ("id", "metric", "left", "right", "claim"))) for item in items
    )
    limitations = doc.get("limitations", [])
    if not isinstance(limitations, list) or not all(isinstance(item, str) for item in limitations):
        raise ValueError("'limitations' is not a list of strings")
    return ReportText(
        title=title,
        metric_origins=dict(origins),
        predictions_intro=predictions_doc.get("intro", ""),
        predictions=predictions,
        predictions_note=predictions_doc.get("note", ""),
        limitations=tuple(limitations),
    )


def _by_scheduler(runs: Sequence[RunMetrics]) -> dict[str, dict[int, ExperimentMetrics]]:
    by_scheduler: dict[str, dict[int, ExperimentMetrics]] = {}
    for run in runs:
        by_scheduler.setdefault(run.scheduler, {})[run.iteration] = run.metrics
    return by_scheduler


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
    heading = " | ".join(f"{run.scheduler} #{run.iteration}" for run in runs)
    lines = ["## 指標", "", f"| 指標 | 出どころ | {heading} |", "| --- | --- " + "| --- " * len(runs) + "|"]
    for row in rows:
        origin = text.metric_origins.get(row.origin_key, "-")
        values = " | ".join(_format_optional(row.value_of(run.metrics)) for run in runs)
        lines.append(f"| {row.label} | {origin} | {values} |")
    lines.append("")
    return lines


def _render_differences(runs: Sequence[RunMetrics], rows: Sequence[MetricRow], *, seed: int) -> list[str]:
    by_scheduler = _by_scheduler(runs)
    lines = ["## スケジューラの間の差", ""]
    if len(by_scheduler) < 2:
        return [*lines, "スケジューラが1つだけなので、差は求められない。", ""]
    lines += [
        (
            "差は、同じ反復の番号の指標どうしの差（前のスケジューラ − 後のスケジューラ）から求める。"
            "両方にある反復が1つなら差そのもの、2つ以上ならブートストラップの95%信頼区間を示す。"
        ),
        "",
    ]
    for left, right in itertools.combinations(sorted(by_scheduler), 2):
        lines += [f"### {left} − {right}", "", "| 指標 | 差 |", "| --- | --- |"]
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


def _render_predictions(runs: Sequence[RunMetrics], rows: Sequence[MetricRow], text: ReportText, *, seed: int) -> list[str]:
    by_scheduler = _by_scheduler(runs)
    row_by_key = {row.key: row for row in rows}
    lines = ["## 予測", ""]
    if text.predictions_intro:
        lines += [text.predictions_intro, ""]
    for prediction in text.predictions:
        row = row_by_key.get(prediction.metric)
        diff = None
        if row is not None and prediction.left in by_scheduler and prediction.right in by_scheduler:
            diff = _difference(row, by_scheduler[prediction.left], by_scheduler[prediction.right], seed=seed)
        if diff is None:
            lines.append(f"- {prediction.id}: {prediction.claim} — n/a（この指標が、どちらかのスケジューラの反復で求まらなかった）")
        else:
            direction = _diff_direction(diff, prediction.left, prediction.right)
            lines.append(f"- {prediction.id}: {prediction.claim} — 差 {_format_diff(diff)}（{direction}）")
    lines.append("")
    if text.predictions_note:
        lines += [text.predictions_note, ""]
    return lines


def render_report(runs: Sequence[RunMetrics], text: ReportText, *, seed: int) -> str:
    """Renders the report of runs, in any number of schedulers and iterations: every run's
    metrics, the difference between each pair of schedulers, and the predictions and
    limitations the experiment wrote."""
    ordered = sorted(runs, key=lambda run: (run.scheduler, run.iteration))
    rows = _metric_rows(ordered)
    lines = [f"# {text.title}", ""]
    lines += _render_metrics_table(ordered, rows, text)
    lines += _render_differences(ordered, rows, seed=seed)
    if text.predictions:
        lines += _render_predictions(ordered, rows, text, seed=seed)
    if text.limitations:
        lines += ["## 結果の限界", "", *(f"- {item}" for item in text.limitations), ""]
    return "\n".join(lines)


if __name__ == "__main__":
    main()
