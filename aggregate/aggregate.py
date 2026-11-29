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


def _parsed_resources(raw: dict[str, str] | None) -> dict[str, float]:
    return {k: parse_quantity(v) for k, v in (raw or {}).items()}


_GPU_RESOURCE_KEY_RE = re.compile(r"^gpu-\d+$")


def _gpu_sum(resources: dict[str, float]) -> float:
    """Sums only resources' GPU-indexed entries (keys matching
    _GPU_RESOURCE_KEY_RE, e.g. "gpu-0"), for incrementally maintaining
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
            except (KeyError, TypeError, ValueError) as e:
                # A malformed CSV (a missing column, a row with fewer columns
                # than the header — csv.DictReader fills those in as None, so
                # float() raises TypeError, not ValueError (round2 review,
                # nits) — or a value that is not a number): the same "name the
                # file" treatment parse_record's own except gets above (round1
                # review, nits), instead of a bare traceback that does not say
                # which fragmentation file was bad.
                print(f"error: failed to parse fragmentation series for {profile} from {path}: {e}", file=sys.stderr)
                return 1
    else:
        # Without --fragmentation-dir, fragmentation_rate and
        # pending_gpu_request_milli are silently n/a in the report (round1
        # review, nits): warn the same way a skipped record does, so a
        # forgotten flag does not look like a clean run.
        print("warning: --fragmentation-dir not given; fragmentation_rate and pending_gpu_request_milli will be n/a", file=sys.stderr)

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
    gpu-N) keeps that mislabeling from happening, and also keeps this loop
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
    # always cpu/memory, never a gpu-N key), with any gpu-N key filtered out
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
    # 置けない空き資源の量 is an integral, not an average (round3 review,
    # correctness Must): GLOSSARY.md defines it as "…資源ごとの空きの合計を時間
    # で積分した量", so its unit is the resource's own amount times seconds
    # (parse_quantity's base units: cores·s for cpu, bytes·s for memory).
    # Dividing by the window's length, the way the load metrics above do,
    # reported a number 1/(投入期間の長さ) of the defined one under the
    # defined name.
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
        lines.append(
            f"| 置けない空き資源の量:{r}(資源の量×秒) | 共通 | {_format_optional(a)} | {_format_optional(b)} | {_format_diff(diff) if diff else 'n/a'} |"
        )
    lines.append("")
    return lines


def _diff_direction(diff: DiffResult) -> str:
    """FGDの方が小さい/Tetrisの方が小さい/差が無いを、diffの値から決める。

    diff.raw（版が1つのときの素の差）と diff.ci（版が複数のときのブート
    ストラップ信頼区間）のどちらでも向きを決められるようにする（round1
    レビュー、correctness nits: 以前は `diff.raw or 0` だけを見ており、
    ci側が使われる（版が複数になる）と常に「差が無い」になっていた）。
    ciは両端の符号がそろっているときだけ向きを決め、ゼロをまたぐときは
    「差が無い」とする。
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
        return "FGDの方が小さい"
    if value > 0:
        return "Tetrisの方が小さい"
    return "差が無い"


def _render_predictions(fgd: ExperimentMetrics, tetris: ExperimentMetrics, *, seed: int) -> list[str]:
    lines = ["## 予測", "", "流す前に書いた3つの予測（spec.mdの決まり13）と、結果の差（FGD − Tetris）の向きと大きさ。", ""]

    def line(label: str, claim: str, a: float | None, b: float | None) -> str:
        diff = _diff_or_none(a, b, seed=seed)
        if diff is None:
            return f"- {label}: {claim} — n/a（どちらかの run でこの指標が求まらなかった）"
        value = _format_diff(diff)
        return f"- {label}: {claim} — 差 {value}（{_diff_direction(diff)}）"

    lines.append(
        line(
            "P1a",
            "割り当てられないGPUの割合は、FGDの方が小さい（FGDの主張）",
            fgd.unallocatable_gpu_fraction,
            tetris.unallocatable_gpu_fraction,
        )
    )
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
        (
            "- この実験は判定（当たり外れの統計的な検定）を行わない。版と反復がそれぞれ1つずつで、"
            "信頼区間を出せないため（上の「予測」を参照）。"
        ),
        (
            "- Tetrisの再実装は、本文§3.2〜3.4からの拡張を含む: a − ε·pを最大化する形で符号を解釈し、"
            "GPUをCPU・メモリと並ぶ1つの資源としてノードの空きの合計に含めている。公平性のつまみ"
            "（f）とDAGのbarrierは使わず、ディスク・ネットワーク・リモート資源のペナルティは扱わない。"
        ),
        (
            "- 縮めたクラスタ（openbの約1/20、ノードの形ごとの割合を保って縮めたもの）の上で動かしている。"
            "元の1213台のクラスタでの結果とは異なりうる。"
        ),
        (
            "- 「置けない空き資源の量」は用語集の定義どおり、投入期間について時間で積分した量で、"
            "単位は資源の量×秒（cpuはコア×秒、memoryはバイト×秒）。ほかの指標のような時間平均ではない。"
        ),
        (
            "- 「置けない空き資源の量」はcpu・memoryについてだけ求めている。待機中のPodのGPUの要求"
            "（gpu-milli/gpu-count）は、評価器の記録のtask_immutable.resource_requestには乗らない"
            "（Pod templateのannotationにしか無いため）ので、GPUについての置けない空き資源は求めていない。"
        ),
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
