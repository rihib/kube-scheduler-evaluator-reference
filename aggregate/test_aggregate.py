# /// script
# requires-python = ">=3.12"
# dependencies = [
#   "numpy",
# ]
# ///

"""Unit and integration tests for aggregate.py.

Run with: uv run --with pytest aggregate/test_aggregate.py
Integration tests are marked `integration`; run only unit tests with
`uv run --with pytest aggregate/test_aggregate.py -m "not integration"`.
"""

from __future__ import annotations

import json
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import aggregate


def record_text(header: dict, transitions: list[dict]) -> str:
    """Builds one record's raw JSONL text (header line + transition lines), the
    shape parse_record takes."""
    lines = [json.dumps(header)] + [json.dumps(t) for t in transitions]
    return "\n".join(lines) + "\n"


def write_record_file(path: Path, header: dict, transitions: list[dict]) -> None:
    path.write_text(record_text(header, transitions))


def sample_header(**overrides) -> dict:
    header = {
        "evaluation_id": "eval-1",
        "scenario_id": "scenario-1",
        "iteration": 0,
        "input": {
            "id": "input-v1",
            "seed": "seed-1",
            "params": {"rho": "0.5", "shrink": "0.05"},
        },
        "execution": {
            "evaluator_version": "def456",
            "caller_commit": "abc123",
            "hardware": "test-machine",
        },
        "scheduler": {"kind": "kube-scheduler", "profile": "LeastAllocated"},
    }
    header.update(overrides)
    return header


SAMPLE_TRANSITIONS = [
    {
        "time": "2024-01-01T00:00:00.000000000Z",
        "seq": 1,
        "operation": "create_task",
        "component_id": "instance-1",
        "task_id": "task-1",
        "state": "instance_status",
        "before": None,
        "after": "pending",
        "task_immutable": {
            "owner": "u1",
            "group": "g1",
            "job_id": "job-1",
            "resource_request": {"cpu": "1", "memory": "1Gi", "nvidia.com/gpu": "0"},
            "resource_limit": {"cpu": "1", "memory": "1Gi", "nvidia.com/gpu": "0"},
            "priority": 0,
        },
    },
    {
        "time": "2024-01-01T00:00:10.000000000Z",
        "seq": 2,
        "operation": "assign_node",
        "component_id": "instance-1",
        "task_id": "task-1",
        "state": "assigned_node",
        "before": None,
        "after": "node-1",
    },
]


# --- parse_record ---


def test_parse_record_returns_header_fields() -> None:
    text = record_text(sample_header(), [])

    record = aggregate.parse_record(text)

    assert record.header.input_id == "input-v1"
    assert record.header.seed == "seed-1"
    assert record.header.params == {"rho": "0.5", "shrink": "0.05"}
    assert record.header.evaluator_version == "def456"
    assert record.header.caller_commit == "abc123"
    assert record.header.scheduler_profile == "LeastAllocated"
    assert record.header.iteration == 0
    assert record.truncated is False


def test_parse_record_returns_transitions_in_order() -> None:
    text = record_text(sample_header(), SAMPLE_TRANSITIONS)

    record = aggregate.parse_record(text)

    assert len(record.transitions) == 2
    assert record.transitions[0].operation == "create_task"
    assert record.transitions[0].seq == 1
    assert record.transitions[0].task_immutable["owner"] == "u1"
    assert record.transitions[1].operation == "assign_node"
    assert record.transitions[1].after == "node-1"


def test_parse_record_raises_when_the_file_is_empty() -> None:
    with pytest.raises(ValueError, match="empty"):
        aggregate.parse_record("")


def test_parse_record_marks_truncated_when_the_last_line_is_cut_mid_write() -> None:
    # A write interrupted mid-line leaves a
    # dangling fragment, not valid JSON, on the last line.
    text = record_text(sample_header(), SAMPLE_TRANSITIONS) + '{"time": "2024-01-01T00:00:20'

    record = aggregate.parse_record(text)

    assert record.truncated is True
    # The dropped fragment carried no complete transition, so the two complete
    # ones before it are still readable.
    assert len(record.transitions) == 2


def test_parse_record_is_not_truncated_for_a_genuinely_short_complete_record() -> None:
    # A record that is short because the run itself was short must not be
    # mistaken for a truncated one: nothing here is cut off mid-line.
    text = record_text(sample_header(), SAMPLE_TRANSITIONS[:1])

    record = aggregate.parse_record(text)

    assert record.truncated is False
    assert len(record.transitions) == 1


def test_parse_record_raises_when_a_non_last_line_is_malformed() -> None:
    # Only the last line being malformed is explained by a mid-write cut; a
    # malformed line anywhere else is a different, genuine corruption.
    text = record_text(sample_header(), [])[:-1] + "\nnot json at all\n" + json.dumps(SAMPLE_TRANSITIONS[0]) + "\n"

    with pytest.raises(json.JSONDecodeError):
        aggregate.parse_record(text)


def test_parse_record_raises_when_only_line_is_cut_mid_write() -> None:
    # Dropping the sole (truncated) line leaves nothing to parse a header from.
    with pytest.raises(ValueError, match="empty"):
        aggregate.parse_record('{"evaluation_id": "eval-1"')


# --- read_record_texts_from_folder ---


def test_parse_record_raises_when_the_header_line_is_not_a_json_object() -> None:
    # a line that is valid JSON but not an
    # object is a malformed record, which run() reports with the file's name.
    # Without this check it crashed deeper in with a TypeError that run()'s
    # narrowed except does not catch, so the reader never learned which file
    # was bad.
    with pytest.raises(ValueError, match="JSON object"):
        aggregate.parse_record("123\n")


def test_parse_record_raises_when_a_transition_line_is_not_a_json_object() -> None:
    header = json.dumps(sample_header())
    with pytest.raises(ValueError, match="JSON object"):
        aggregate.parse_record(f"{header}\n[1, 2]\n")


@pytest.mark.parametrize("field", ["input", "execution", "scheduler"])
def test_parse_record_raises_when_a_header_section_is_not_a_json_object(field: str) -> None:
    # the header line being an object is not
    # enough. Its sections are read one level deeper, so a record where one of
    # them is a bare value crashed with a TypeError that run()'s except does
    # not catch, losing the name of the file that was corrupt.
    text = record_text(sample_header(**{field: "openb"}), [])

    with pytest.raises(ValueError, match=f'header field "{field}" is not a JSON object'):
        aggregate.parse_record(text)


def test_read_record_texts_from_folder_reads_every_jsonl_file(tmp_path: Path) -> None:
    write_record_file(tmp_path / "run-a.jsonl", sample_header(scheduler={"profile": "LeastAllocated"}), [])
    write_record_file(tmp_path / "run-b.jsonl", sample_header(scheduler={"profile": "MostAllocated"}), [])
    (tmp_path / "not-a-record.txt").write_text("ignore me")

    texts = aggregate.read_record_texts_from_folder(tmp_path)

    assert len(texts) == 2
    paths = [path for path, _ in texts]
    assert all(p.suffix == ".jsonl" for p in paths)
    assert sum("LeastAllocated" in t for _, t in texts) == 1
    assert sum("MostAllocated" in t for _, t in texts) == 1


# --- parse_quantity ---


@pytest.mark.parametrize(
    "value,expected",
    [
        ("0", 0.0),
        ("4", 4.0),
        ("500m", 0.5),
        ("1500m", 1.5),
        ("1Gi", 1024.0**3),
        ("2Ki", 2.0 * 1024),
        ("1G", 1_000_000_000.0),
    ],
)
def test_parse_quantity(value: str, expected: float) -> None:
    assert aggregate.parse_quantity(value) == pytest.approx(expected)


# --- parse_time ---


def test_parse_time_orders_chronologically() -> None:
    a = aggregate.parse_time("2024-01-01T00:00:00.000000000Z")
    b = aggregate.parse_time("2024-01-01T00:00:10.500000000Z")
    assert b - a == pytest.approx(10.5)


def test_parse_time_same_instant_is_equal() -> None:
    a = aggregate.parse_time("2024-01-01T00:00:00.000000000Z")
    b = aggregate.parse_time("2024-01-01T00:00:00.000000000Z")
    assert a == b


def test_parse_time_handles_a_non_utc_offset() -> None:
    # the +HH:MM/-HH:MM branch (record.go's time format
    # can carry one, even though the evaluator always writes "Z" today) had no
    # test.
    utc = aggregate.parse_time("2024-01-01T00:00:00.000000000Z")
    plus_nine = aggregate.parse_time("2024-01-01T09:00:00.000000000+09:00")
    assert utc == pytest.approx(plus_nine)


def test_parse_time_rejects_an_invalid_string() -> None:
    # the "does not match the virtual-time format" error
    # path had no test.
    with pytest.raises(ValueError, match="not a virtual time"):
        aggregate.parse_time("not a time")


# --- RecordBuilder (shared by compute_experiment_metrics and run tests) ---


class RecordBuilder:
    """Builds a transition list with the same shape record.go's Manager writes,
    so metrics tests exercise the replay the way a real record would."""

    def __init__(self) -> None:
        self._seq = 0
        self.transitions: list[aggregate.Transition] = []

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _write(self, time, op, component_id, task_id="", state="", state_key="", before=None, after=None, task_immutable=None):
        self.transitions.append(
            aggregate.Transition(
                time=f"2024-01-01T00:00:{time:02d}.000000000Z",
                seq=self._next_seq(),
                operation=op,
                component_id=component_id,
                task_id=task_id or None,
                state=state,
                state_key=state_key or None,
                before=before,
                after=after,
                task_immutable=task_immutable,
            )
        )

    def register_node(self, time, node_id, capacity: dict[str, str]) -> RecordBuilder:
        self._write(time, "register_node", node_id, state="resource_capacity", after=capacity)
        return self

    def create_task(
        self, time, task_id, instance_id, cpu="1", memory="0", gpu="0", gpu_shares: list[str] | None = None, request_detail: dict | None = None
    ) -> RecordBuilder:
        immutable = {
            "owner": "u1",
            "group": "g1",
            "job_id": task_id,
            "resource_request": {"cpu": cpu, "memory": memory, "nvidia.com/gpu": gpu},
            "resource_limit": {"cpu": cpu, "memory": memory, "nvidia.com/gpu": gpu},
            "priority": 0,
        }
        if gpu_shares is not None:
            immutable["request_detail"] = {"gpu": {"shares": gpu_shares}}
        if request_detail is not None:
            immutable["request_detail"] = request_detail
        self._write(time, "create_task", instance_id, task_id=task_id, state="instance_status", after="pending", task_immutable=immutable)
        self._write(time, "create_task", instance_id, task_id=task_id, state="assigned_node", after=None)
        return self

    def bind(self, time, task_id, instance_id, node_id, allocated: dict[str, str]) -> RecordBuilder:
        self._write(time, "assign_node", instance_id, task_id=task_id, state="assigned_node", after=node_id)
        self._write(time, "assign_node", node_id, task_id=task_id, state="allocated_resource", state_key=instance_id, after=allocated)
        self._write(time, "start", instance_id, task_id=task_id, state="instance_status", before="pending", after="running")
        return self

    def complete(self, time, task_id, instance_id, node_id, allocated: dict[str, str]) -> RecordBuilder:
        # record.go's Complete: writes the completion, then releases the
        # instance's allocation (its own `release` helper).
        self._write(time, "complete", instance_id, task_id=task_id, state="instance_status", before="running", after="completed")
        self._write(time, "release", node_id, task_id=task_id, state="allocated_resource", state_key=instance_id, before=allocated, after=None)
        return self

    def reject(self, time, task_id, instance_id) -> RecordBuilder:
        self._write(time, "reject", instance_id, task_id=task_id, state="instance_status", before="pending", after="rejected")
        return self

    def deregister_node(self, time, node_id) -> RecordBuilder:
        self._write(time, "deregister_node", node_id, state="node_information", before=True, after=None)
        return self

    def delete(self, time, task_id, instance_id, node_id, allocated: dict[str, str]) -> RecordBuilder:
        # record.go's Delete: completion-independent removal (e.g. preemption).
        # Reverts assigned_node and releases the allocation, same as Complete.
        self._write(time, "delete", instance_id, task_id=task_id, state="instance_status", before="running", after="deleted")
        self._write(time, "delete", instance_id, task_id=task_id, state="assigned_node", before=node_id, after=None)
        self._write(time, "release", node_id, task_id=task_id, state="allocated_resource", state_key=instance_id, before=allocated, after=None)
        return self


# --- DiffResult ---


def test_diff_result_rejects_neither_raw_nor_ci_set() -> None:
    # the "exactly one of raw/ci" invariant
    # was only a docstring promise; construction must enforce it.
    with pytest.raises(ValueError, match="exactly one"):
        aggregate.DiffResult(raw=None, ci=None)


def test_diff_result_rejects_both_raw_and_ci_set() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        aggregate.DiffResult(raw=1.0, ci=(0.0, 2.0))


# --- bootstrap_diff ---


def test_bootstrap_diff_single_version_returns_the_raw_diff() -> None:
    result = aggregate.bootstrap_diff([4.0], seed=0)

    assert result.raw == pytest.approx(4.0)
    assert result.ci is None


def test_bootstrap_diff_constant_diffs_has_a_degenerate_ci_at_that_value() -> None:
    # Every bootstrap resample of a constant list has the same mean, so the 95% CI
    # collapses to that value regardless of the seed. This gives an expected value
    # that does not depend on how the resampling itself works.
    result = aggregate.bootstrap_diff([3.0, 3.0, 3.0, 3.0], seed=123)

    assert result.raw is None
    assert result.ci == pytest.approx((3.0, 3.0))


def test_bootstrap_diff_same_seed_is_reproducible() -> None:
    diffs = [1.0, 2.0, 3.0, 10.0]

    first = aggregate.bootstrap_diff(diffs, seed=42)
    second = aggregate.bootstrap_diff(diffs, seed=42)

    assert first.ci == second.ci


def test_bootstrap_diff_result_does_not_depend_on_other_calls_sharing_a_seed() -> None:
    # A single bootstrap_diff call must give the same answer whether or not some
    # other metric was bootstrapped first with the same seed: each call builds its own generator from the seed, so calls
    # never share mutable random state.
    diffs = [1.0, 2.0, 3.0, 10.0]

    alone = aggregate.bootstrap_diff(diffs, seed=7)
    aggregate.bootstrap_diff([100.0, -50.0, 3.0], seed=7)  # an unrelated call first
    after_other_call = aggregate.bootstrap_diff(diffs, seed=7)

    assert alone.ci == after_other_call.ci


def test_format_optional_renders_n_a_for_none() -> None:
    assert aggregate._format_optional(None) == "n/a"


def test_format_optional_renders_a_measured_value() -> None:
    assert aggregate._format_optional(0.0) == "0.0000"


# --- the run() CLI's own Fakes and record-text builder ---


class FakeReportWriter:
    def __init__(self) -> None:
        self.texts: dict[str, str] = {}
        self.blobs: dict[str, bytes] = {}

    def write_text(self, relpath: str, content: str) -> None:
        self.texts[relpath] = content

    def write_bytes(self, relpath: str, content: bytes) -> None:
        self.blobs[relpath] = content


def _run_record_text(scheduler_profile: str, rho: float, builder: RecordBuilder, iteration: int = 0, environment: str | None = None) -> str:
    params = {"rho": str(rho)} if environment is None else {"rho": str(rho), "environment": environment}
    header = sample_header(
        iteration=iteration,
        scheduler={"profile": scheduler_profile},
        input={**sample_header()["input"], "params": params},
    )
    return record_text(
        header,
        [
            {
                "time": t.time,
                "seq": t.seq,
                "operation": t.operation,
                "component_id": t.component_id,
                "task_id": t.task_id,
                "state": t.state,
                "state_key": t.state_key,
                "before": t.before,
                "after": t.after,
                "task_immutable": t.task_immutable,
            }
            for t in builder.transitions
        ],
    )


# --- run (the CLI entry) ---


def test_run_fails_when_read_record_texts_raises() -> None:
    # OSError (a real I/O failure, e.g. permission denied) is the error a
    # read_record_texts adapter actually raises for "could not read the
    # records".
    def failing_read(_):
        raise OSError("boom")

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused"],
        read_record_texts=failing_read,
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1


def test_run_lets_a_non_os_error_from_read_record_texts_propagate() -> None:
    # a wide
    # `except Exception` around reading records turned a bug inside
    # read_record_texts into a misleading "failed to read records" message
    # with no traceback. Only OSError is caught; anything else must crash
    # visibly instead.
    def buggy_read(_):
        raise TypeError("not a real I/O failure")

    with pytest.raises(TypeError):
        aggregate.run(
            ["--records-dir", "unused", "--output-dir", "unused"],
            read_record_texts=buggy_read,
            writer_factory=lambda _: FakeReportWriter(),
        )


def test_run_lets_a_non_parsing_error_from_parse_record_propagate(monkeypatch: pytest.MonkeyPatch) -> None:
    # same narrowing on the
    # parse side — parse_record's own bugs (not a malformed-input
    # ValueError/KeyError/JSONDecodeError) must crash visibly instead of being
    # relabeled as "failed to parse <file>".
    def buggy_parse(_text):
        raise TypeError("not a parsing failure")

    monkeypatch.setattr(aggregate, "parse_record", buggy_parse)

    with pytest.raises(TypeError):
        aggregate.run(
            ["--records-dir", "unused", "--output-dir", "unused"],
            read_record_texts=lambda _: [(Path("a.jsonl"), "irrelevant")],
            writer_factory=lambda _: FakeReportWriter(),
        )


def test_run_fails_when_no_records_found() -> None:
    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused"],
        read_record_texts=lambda _: [],
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1


def test_run_fails_when_a_record_fails_to_parse() -> None:
    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused"],
        read_record_texts=lambda _: [(Path("bad.jsonl"), "not json at all")],
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1


def test_run_skips_a_truncated_record_and_still_succeeds_with_the_rest() -> None:
    fgd = RecordBuilder()
    fgd.create_task(0, "task-1", "instance-1")
    fgd.bind(5, "task-1", "instance-1", "node-1", {"cpu": "1"})
    tetris = RecordBuilder()
    tetris.create_task(0, "task-1", "instance-1")
    tetris.bind(5, "task-1", "instance-1", "node-1", {"cpu": "1"})
    good_texts = [
        (Path("fgd.jsonl"), _run_record_text("FGD", 0.5, fgd)),
        (Path("tetris.jsonl"), _run_record_text("Tetris", 0.5, tetris)),
    ]
    # A third ("Extra") record, truncated: it is dropped and the report is made of the rest.
    truncated_text = (Path("c.jsonl"), _run_record_text("Extra", 0.5, fgd) + '{"time": "2024-01-01T00:00:20')
    writer = FakeReportWriter()

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused"],
        read_record_texts=lambda _: [*good_texts, truncated_text],
        writer_factory=lambda _: writer,
    )

    assert code == 0
    assert "report.md" in writer.texts


def test_run_reports_on_the_records_that_remain_and_says_a_record_without_transitions_was_skipped(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # A record cut off right after its header parses as complete but measured
    # nothing, so it is left out of the report and the reader is told so.
    fgd = RecordBuilder()
    fgd.create_task(0, "task-1", "instance-1")
    fgd.bind(10, "task-1", "instance-1", "node-1", {"cpu": "1"})
    header_only = RecordBuilder()
    texts = [
        (Path("fgd.jsonl"), _run_record_text("FGD", 1.1, fgd)),
        (Path("tetris.jsonl"), _run_record_text("Tetris", 1.1, header_only)),
    ]
    writer = FakeReportWriter()

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused"],
        read_record_texts=lambda _: texts,
        writer_factory=lambda _: writer,
    )

    assert code == 0
    assert "Tetris" not in writer.texts["report.md"]
    assert "no transitions" in capsys.readouterr().err


def test_run_fails_when_every_record_has_no_transitions() -> None:
    # with nothing but header-only records
    # there is nothing to aggregate, which must be an error rather than an
    # empty report.
    header_only = RecordBuilder()
    texts = [(Path("a.jsonl"), _run_record_text("FGD", 0.5, header_only))]

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused"],
        read_record_texts=lambda _: texts,
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1


def test_run_fails_when_every_record_is_truncated() -> None:
    fgd = RecordBuilder()
    fgd.create_task(0, "task-1", "instance-1")
    only_truncated = (Path("a.jsonl"), _run_record_text("FGD", 0.5, fgd) + '{"time": "2024-01-01T00:00:20')

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused"],
        read_record_texts=lambda _: [only_truncated],
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1


# --- integration tests: real folders, real adapters ---


@pytest.mark.integration
def test_run_fails_when_records_dir_has_corrupt_jsonl(tmp_path: Path) -> None:
    records_dir = tmp_path / "records"
    records_dir.mkdir()
    (records_dir / "broken.jsonl").write_text("{not valid json\n")
    output_dir = tmp_path / "out"

    code = aggregate.run(["--records-dir", str(records_dir), "--output-dir", str(output_dir)])

    assert code == 1


@pytest.mark.integration
def test_run_fails_when_a_record_file_is_not_utf8(tmp_path: Path) -> None:
    # a record file that is not valid UTF-8 is
    # a corrupt record, an expected failure of reading. read_text raises
    # UnicodeDecodeError, which is a ValueError and not an OSError, so the
    # narrowed except missed it and the command died with a traceback that
    # never named the file.
    records_dir = tmp_path / "records"
    records_dir.mkdir()
    (records_dir / "binary.jsonl").write_bytes(b'{"evaluation_id": "\xff\xfe"}\n')
    output_dir = tmp_path / "out"

    code = aggregate.run(["--records-dir", str(records_dir), "--output-dir", str(output_dir)])

    assert code == 1


@pytest.mark.integration
def test_run_skips_a_record_truncated_on_disk_and_still_succeeds(tmp_path: Path) -> None:
    records_dir = tmp_path / "records"
    records_dir.mkdir()
    output_dir = tmp_path / "out"
    fgd = RecordBuilder()
    fgd.create_task(0, "task-1", "instance-1")
    fgd.bind(5, "task-1", "instance-1", "node-1", {"cpu": "1"})
    tetris = RecordBuilder()
    tetris.create_task(0, "task-1", "instance-1")
    tetris.bind(5, "task-1", "instance-1", "node-1", {"cpu": "1"})
    (records_dir / "fgd.jsonl").write_text(_run_record_text("FGD", 0.5, fgd))
    (records_dir / "tetris.jsonl").write_text(_run_record_text("Tetris", 0.5, tetris))
    # A third ("Extra") record, cut off mid-write on disk: dropped as truncated.
    (records_dir / "cut-off.jsonl").write_text(_run_record_text("Extra", 0.5, fgd) + '{"time": "2024-01-01T00:00:20')

    code = aggregate.run(["--records-dir", str(records_dir), "--output-dir", str(output_dir)])

    assert code == 0
    assert (output_dir / "report.md").exists()


@pytest.mark.integration
def test_run_fails_when_records_dir_is_missing(tmp_path: Path) -> None:
    output_dir = tmp_path / "out"

    code = aggregate.run(["--records-dir", str(tmp_path / "does-not-exist"), "--output-dir", str(output_dir)])

    assert code == 1


# --- parse_fragmentation_csv ---


def test_parse_fragmentation_csv_parses_every_row() -> None:
    text = (
        "time,fragmentation_amount_milli,gpu_free_milli,pending_gpu_request_milli\n"
        "2024-01-01T00:00:00.000000000Z,500,1000,500\n"
        "2024-01-01T00:00:10.000000000Z,250,500,0\n"
    )

    rows = aggregate.parse_fragmentation_csv(text)

    assert len(rows) == 2
    assert rows[0].time == "2024-01-01T00:00:00.000000000Z"
    assert rows[0].fragmentation_amount_milli == pytest.approx(500.0)
    assert rows[0].gpu_free_milli == pytest.approx(1000.0)
    assert rows[0].pending_gpu_request_milli == pytest.approx(500.0)
    assert rows[1].pending_gpu_request_milli == pytest.approx(0.0)


# --- submission_period ---


def test_submission_period_spans_first_to_last_create_task() -> None:
    b = RecordBuilder()
    b.create_task(0, "task-1", "instance-1")
    b.create_task(5, "task-2", "instance-2")
    b.create_task(20, "task-3", "instance-3")

    period = aggregate.submission_period(b.transitions)

    assert period is not None
    start, end = period
    assert end - start == pytest.approx(20.0)


def test_submission_period_is_none_without_any_create_task() -> None:
    assert aggregate.submission_period([]) is None


# --- compute_experiment_metrics ---


def _frag_row(time_sec: int, amount: float, free: float, pending: float) -> aggregate.FragmentationRow:
    return aggregate.FragmentationRow(
        time=f"2024-01-01T00:00:{time_sec:02d}.000000000Z",
        fragmentation_amount_milli=amount,
        gpu_free_milli=free,
        pending_gpu_request_milli=pending,
    )


def test_compute_experiment_metrics_averages_unallocatable_gpu_fraction_over_submission_period() -> None:
    # 投入期間は[0,20]。ノードは1GPU(1000)、t=0は全て空き(不可割当=1.0)、
    # t=10からt=20(投入期間の終わり)まで半分使用(不可割当=0.5)。
    # 時間平均 = (1.0*10 + 0.5*10) / 20 = 0.75。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"gpu#0": "1"})
    b.create_task(0, "task-1", "instance-1", gpu="500m")
    b.create_task(20, "task-2", "instance-2")  # 投入期間の終わりを示す
    b.bind(10, "task-1", "instance-1", "node-1", {"gpu#0": "500m"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.unallocatable_gpu_fraction == pytest.approx(0.75)


def test_compute_experiment_metrics_averages_used_node_count_over_submission_period() -> None:
    # 投入期間は[0,20]。t=0はどのノードも未使用(0台)、t=10からノード1台が使用される。
    # 時間平均 = (0*10 + 1*10) / 20 = 0.5。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "10"})
    b.create_task(0, "task-1", "instance-1", cpu="1")
    b.create_task(20, "task-2", "instance-2")
    b.bind(10, "task-1", "instance-1", "node-1", {"cpu": "1"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.used_node_count == pytest.approx(0.5)


def test_compute_experiment_metrics_averages_fragmentation_rate_from_the_time_series() -> None:
    # 断片化率の時系列(fragrateコマンドの出力を模す)から、投入期間[0,20]での
    # 比の時間平均を求める: t=0でamount/free=500/1000=0.5が10秒、
    # t=10でamount/free=250/500=0.5が残り10秒 -> 時間平均は0.5。
    b = RecordBuilder()
    b.create_task(0, "task-1", "instance-1")
    b.create_task(20, "task-2", "instance-2")
    rows = [_frag_row(0, 500, 1000, 500), _frag_row(10, 250, 500, 0)]

    metrics = aggregate.compute_experiment_metrics(b.transitions, rows)

    assert metrics.fragmentation_rate == pytest.approx(0.5)
    # 待機中のGPU要求も同じ時系列から時間平均される: (500*10 + 0*10) / 20 = 250。
    assert metrics.pending_gpu_request_milli == pytest.approx(250.0)


def test_compute_experiment_metrics_counts_a_time_point_with_no_free_gpu_as_zero_fragmentation() -> None:
    # 空きGPUが0の時点は、断片化の量も0に
    # しかなり得ないので断片化率は0。その行を標本から落とすと、
    # _time_weighted_averageの階段のせいで直前の率がその区間ずっと続き、
    # 断片化率が静かに過大に出る。
    # 投入期間は[0,20]。t=0は500/1000=0.5が10秒、t=10は空きGPUが0なので0が
    # 10秒 -> 時間平均は0.25。空きGPU0の行を落とすと0.5のままになる。
    b = RecordBuilder()
    b.create_task(0, "task-1", "instance-1")
    b.create_task(20, "task-2", "instance-2")
    rows = [_frag_row(0, 500, 1000, 0), _frag_row(10, 0, 0, 0)]

    metrics = aggregate.compute_experiment_metrics(b.transitions, rows)

    assert metrics.fragmentation_rate == pytest.approx(0.25)


def test_compute_experiment_metrics_is_none_for_gpu_metrics_without_a_fragmentation_series() -> None:
    b = RecordBuilder()
    b.create_task(0, "task-1", "instance-1")
    b.create_task(10, "task-2", "instance-2")

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.fragmentation_rate is None
    assert metrics.pending_gpu_request_milli is None


def test_compute_experiment_metrics_computes_wait_time_mean_over_placed_instances_only() -> None:
    # instance-2はまだ配置されていないので、待機時間が定義できず除く
    # (「最初の配置の時刻 − 投入の時刻」は配置があってはじめて求まる)。
    b = RecordBuilder()
    b.create_task(0, "task-1", "instance-1")
    b.bind(5, "task-1", "instance-1", "node-1", {"cpu": "1"})
    b.create_task(0, "task-2", "instance-2")  # 配置されないまま

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.wait_time_mean == pytest.approx(5.0)


def test_compute_experiment_metrics_computes_jct_mean_and_median() -> None:
    b = RecordBuilder()
    b.create_task(0, "task-1", "instance-1")
    b.bind(0, "task-1", "instance-1", "node-1", {"cpu": "1"})
    b.complete(10, "task-1", "instance-1", "node-1", {"cpu": "1"})
    b.create_task(0, "task-2", "instance-2")
    b.bind(0, "task-2", "instance-2", "node-1", {"cpu": "1"})
    b.complete(30, "task-2", "instance-2", "node-1", {"cpu": "1"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.jct_mean == pytest.approx(20.0)
    assert metrics.jct_median == pytest.approx(20.0)


def test_compute_experiment_metrics_computes_makespan_from_first_submission_to_last_completion() -> None:
    b = RecordBuilder()
    b.create_task(0, "task-1", "instance-1")
    b.bind(0, "task-1", "instance-1", "node-1", {"cpu": "1"})
    b.complete(10, "task-1", "instance-1", "node-1", {"cpu": "1"})
    b.create_task(5, "task-2", "instance-2")
    b.bind(5, "task-2", "instance-2", "node-1", {"cpu": "1"})
    b.complete(50, "task-2", "instance-2", "node-1", {"cpu": "1"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.makespan == pytest.approx(50.0)


def test_compute_experiment_metrics_restricts_unplaceable_free_to_the_submission_period() -> None:
    # 投入期間は[0,10](task-1がt=0、task-2がt=10で投入される)。task-1(cpu=8、
    # 配置されないまま待機を続ける)は、t=0からt=10まではcpu=10のノードが1台
    # あるので置ける(断片化していない)。t=20で、そのノードをcpu=5の2台に
    # 入れ替えると、合計は足りる(10>=8)がどちらのノード単体にも足りなくなり、
    # 投入期間の外(t=20以降)でだけ断片化する。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "10"})
    b.create_task(0, "task-1", "instance-1", cpu="8")
    b.create_task(10, "task-2", "instance-2", cpu="0")  # 投入期間の終わり
    b.deregister_node(20, "node-1")
    b.register_node(20, "node-2", {"cpu": "5"})
    b.register_node(20, "node-3", {"cpu": "5"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.unplaceable_free.get("cpu", 0.0) == pytest.approx(0.0)


def test_compute_experiment_metrics_unplaceable_free_integrates_over_time_instead_of_averaging() -> None:
    # 用語集（services/maui/GLOSSARY.md の
    # 「置けない空き資源の量」）の定義は「…要求を満たすノードが無いものが1つでも
    # ある間について、資源ごとの空きの合計を時間で積分した量」。単位は
    # 「資源の量 × 秒」で、投入期間の時間平均（資源の量）ではない。
    # 投入期間は[0,20]。cpu=5のノード2台に対し、cpu=8のtask-1が投入期間を通じて
    # 待機し続ける(合計10>=8だがどちらの単体にも足りない)ので、全区間で
    # 置けない空き資源=10が続く。積分 = 10 × 20秒 = 200。
    # 時間平均で求めていれば10になる。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "5"})
    b.register_node(0, "node-2", {"cpu": "5"})
    b.create_task(0, "task-1", "instance-1", cpu="8")
    b.create_task(20, "task-2", "instance-2", cpu="0")  # 投入期間の終わり

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.unplaceable_free["cpu"] == pytest.approx(200.0)


def test_compute_experiment_metrics_counts_an_extended_resource_by_its_name_as_unplaceable_free() -> None:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "10", "nvidia.com/gpu": "1"})
    b.register_node(0, "node-2", {"cpu": "10", "nvidia.com/gpu": "1"})
    b.create_task(0, "task-1", "instance-1", cpu="1", gpu="2")
    b.create_task(20, "task-2", "instance-2", cpu="0")

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.unplaceable_free["nvidia.com/gpu"] == pytest.approx(40.0)


def test_compute_experiment_metrics_unplaceable_free_falls_back_to_zero_once_nothing_is_pending() -> None:
    # 置けない空き資源の量は、待機中のPodが
    # 無くなった時点で0に戻らなければならない。_time_weighted_averageは最後の
    # 標本の値を窓の終わりまで続く階段として扱うので、待機が無い時点で標本を
    # 積まないと、解消したあとも直前の「置けない量」がずっと続いたことになる。
    # 投入期間は[0,20]。t=0はtask-1(cpu=8)が待機中で、cpu=5のノード2台では
    # 合計(10)は足りるがどちらの単体にも足りない -> 置けない空き資源=10。
    # t=5にcpu=10のノードが増えてtask-1が配置され、待機が無くなる -> 0。
    # 時間での積分 = 10*5 + 0*15 = 50。標本を積まなければ、解消後も10が続いた
    # ことになり 10*20 = 200 になる。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "5"})
    b.register_node(0, "node-2", {"cpu": "5"})
    b.create_task(0, "task-1", "instance-1", cpu="8")
    b.register_node(5, "node-3", {"cpu": "10"})
    b.bind(5, "task-1", "instance-1", "node-3", {"cpu": "8"})
    b.create_task(20, "task-2", "instance-2", cpu="0")  # 投入期間の終わり

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.unplaceable_free["cpu"] == pytest.approx(50.0)


def test_compute_experiment_metrics_reports_unplaceable_free_even_when_nothing_ever_waits() -> None:
    # どの時点でも待機中のPodが無い記録でも、
    # 置けない空き資源の量は「0」として報告されなければならない(待機中の要求の
    # 資源からだけ標本を積むと、空のdictになり、_render_metrics_tableが
    # 「置けない空き資源の量」の行を1つも出さなくなる)。
    # どのPodも投入と同じ時点で配置されるので、どの時点でも待機中は空。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "10"})
    b.create_task(0, "task-1", "instance-1", cpu="1")
    b.bind(0, "task-1", "instance-1", "node-1", {"cpu": "1"})
    b.create_task(10, "task-2", "instance-2", cpu="1")
    b.bind(10, "task-2", "instance-2", "node-1", {"cpu": "1"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.unplaceable_free["cpu"] == pytest.approx(0.0)


def test_compute_experiment_metrics_never_puts_a_gpu_resource_in_unplaceable_free() -> None:
    # 待機中のPodの要求(task_immutable.
    # resource_request)にはGPUの要求が決して乗らない(Pod templateの
    # annotationにしか無い)。cpuだけの要求で断片化(置けない空き資源)が起きた
    # 時点でも、ノードがgpu#0を持っていても、unplaceable_freeにgpu#0の行が
    # 出てはならない(GPU以外の判定でGPUの行が埋まる食い違いを防ぐ)。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "5", "gpu#0": "1000"})
    b.register_node(0, "node-2", {"cpu": "5", "gpu#0": "1000"})
    b.create_task(0, "task-1", "instance-1", cpu="8")  # どちらのノード単体にも足りない
    b.create_task(10, "task-2", "instance-2", cpu="0")  # 投入期間の終わり

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert "gpu#0" not in metrics.unplaceable_free
    assert metrics.unplaceable_free.get("cpu", 0.0) > 0.0


def test_compute_experiment_metrics_used_node_count_drops_when_a_used_node_is_deregistered() -> None:
    # 使われたノードの数は足し引きで保つので、
    # 割り当てのあるノードが登録解除された時点で1台減らなければならない
    # (減らさなければ、そのノードは消えたあともずっと「使われている」ことに
    # なり、報告の中心の値が静かに過大になる)。
    # 投入期間は[0,20]。t=0にnode-1が使われ(1台)、t=10でnode-1が登録解除
    # される(0台) -> 時間平均 = (1*10 + 0*10) / 20 = 0.5。減らさなければ1.0。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "10", "gpu#0": "1000"})
    b.register_node(0, "node-2", {"cpu": "10", "gpu#0": "1000"})
    b.create_task(0, "task-1", "instance-1", cpu="1")
    b.bind(0, "task-1", "instance-1", "node-1", {"cpu": "1", "gpu#0": "500"})
    b.deregister_node(10, "node-1")
    b.create_task(20, "task-2", "instance-2", cpu="0")  # 投入期間の終わり

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.used_node_count == pytest.approx(0.5)


def test_compute_experiment_metrics_unallocatable_gpu_fraction_drops_a_deregistered_nodes_allocation() -> None:
    # GPUの容量と割り当ての合計も足し引きで保つ
    # ので、割り当てのあるノードが登録解除された時点で、容量と割り当ての
    # 両方からそのノードの分が引かれなければならない。
    # 投入期間は[0,20]。t=0は容量2000・割り当て500 -> 不可割当=0.75が10秒。
    # t=10でnode-1(割り当て500)が消え、容量1000・割り当て0 -> 1.0が10秒。
    # 時間平均 = (0.75*10 + 1.0*10) / 20 = 0.875。割り当てを引き忘れると
    # t=10以降が(1 - 500/1000)=0.5になり、時間平均は0.625になる。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "10", "gpu#0": "1000"})
    b.register_node(0, "node-2", {"cpu": "10", "gpu#0": "1000"})
    b.create_task(0, "task-1", "instance-1", cpu="1")
    b.bind(0, "task-1", "instance-1", "node-1", {"cpu": "1", "gpu#0": "500"})
    b.deregister_node(10, "node-1")
    b.create_task(20, "task-2", "instance-2", cpu="0")  # 投入期間の終わり

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.unallocatable_gpu_fraction == pytest.approx(0.875)


def test_compute_experiment_metrics_used_node_count_is_not_stuck_by_floating_point_residue() -> None:
    # node_allocatedはfloatの加減算で
    # 更新される。0.1(=100m)を足して0.2(=200m)を足し、0.1・0.2の順で引くと
    # 浮動小数の誤差でわずかな残差が正のまま残る(0.1+0.2-0.1-0.2 != 0.0)。
    # 使われたノードの数は、割り当てられたinstanceの個数(整数)で数えるので、
    # 残差があってもt=5以降は「使われていない」と正しく判定される。
    # もし資源の合計の符号で数えていれば、残差のせいでt=5以降もずっと
    # 使われたまま(時間平均1.0)になってしまう。
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "10"})
    b.create_task(0, "task-1", "instance-1", cpu="100m")
    b.bind(0, "task-1", "instance-1", "node-1", {"cpu": "100m"})
    b.create_task(0, "task-2", "instance-2", cpu="200m")
    b.bind(0, "task-2", "instance-2", "node-1", {"cpu": "200m"})
    b.complete(5, "task-1", "instance-1", "node-1", {"cpu": "100m"})
    b.complete(5, "task-2", "instance-2", "node-1", {"cpu": "200m"})
    b.create_task(10, "task-3", "instance-3", cpu="0")  # 投入期間の終わり

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    # [0,5)は使われている(1)、[5,10)は使われていない(0): 時間平均0.5。
    # 残差のせいで[5,10)も使われたままなら1.0になってしまう。
    assert metrics.used_node_count == pytest.approx(0.5)


# --- compute_experiment_metrics: the metrics at the point where the requested GPUs reach X% of the capacity ---


def _two_gpu_cluster() -> RecordBuilder:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"gpu#0": "1000"})
    b.register_node(0, "node-2", {"gpu#0": "1000"})
    return b


def test_compute_experiment_metrics_reads_the_unallocatable_gpu_fraction_at_the_time_the_requested_gpus_reach_the_percent() -> None:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["500"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "500"})
    b.create_task(5, "task-2", "instance-2", gpu_shares=["1000"])
    b.bind(5, "task-2", "instance-2", "node-2", {"gpu#0": "1000"})
    b.create_task(10, "task-3", "instance-3", gpu_shares=["500"])
    b.bind(20, "task-3", "instance-3", "node-1", {"gpu#0": "500"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.unallocatable_gpu_fraction == pytest.approx(0.25)


def _one_gpu_cluster_arriving_around_100_percent() -> RecordBuilder:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"gpu#0": "1000"})
    b.create_task(0, "task-1", "instance-1", gpu_shares=["500"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "500"})
    b.create_task(5, "task-2", "instance-2", gpu_shares=["490"])
    b.create_task(10, "task-3", "instance-3", gpu_shares=["10"])
    b.bind(12, "task-2", "instance-2", "node-1", {"gpu#0": "490"})
    b.create_task(15, "task-4", "instance-4", gpu_shares=["4"])
    b.create_task(20, "task-5", "instance-5", gpu_shares=["100"])
    return b


def test_compute_experiment_metrics_averages_the_unallocatable_gpu_fraction_over_every_time_the_requested_gpus_round_to_the_percent() -> None:
    b = _one_gpu_cluster_arriving_around_100_percent()

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.unallocatable_gpu_fraction == pytest.approx(0.255)


def _jumping_around_100_percent(requested: list[tuple[int, str, str]]) -> RecordBuilder:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"gpu#0": "1000"})
    for i, (second, shares, allocated) in enumerate(requested, start=1):
        b.create_task(second, f"task-{i}", f"instance-{i}", gpu_shares=[shares])
        if allocated != "0":
            b.bind(second, f"task-{i}", f"instance-{i}", "node-1", {"gpu#0": allocated})
    return b


def test_compute_experiment_metrics_averages_over_the_neighbouring_percents_when_no_time_rounds_to_the_percent() -> None:
    b = _jumping_around_100_percent([(0, "980", "100"), (5, "10", "100"), (10, "20", "200"), (15, "10", "600")])

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.unallocatable_gpu_fraction == pytest.approx((0.8 + 0.6) / 2)


def test_compute_experiment_metrics_finishes_in_seconds_when_twenty_thousand_tasks_arrive_with_a_series_row_each() -> None:
    arrivals = 20000
    start = datetime(2024, 1, 1, tzinfo=UTC)

    def at(second: int) -> str:
        return (start + timedelta(seconds=second)).strftime("%Y-%m-%dT%H:%M:%S.000000000Z")

    b = RecordBuilder()
    b.register_node(0, "node-1", {"gpu#0": "1000"})
    for i in range(arrivals):
        b.create_task(0, f"task-{i}", f"instance-{i}", gpu_shares=["1"])
        b.bind(0, f"task-{i}", f"instance-{i}", "node-1", {"gpu#0": "1"})
        b.complete(0, f"task-{i}", f"instance-{i}", "node-1", {"gpu#0": "1"})
    transitions_per_task = 7
    stamped = [
        aggregate.Transition(**{**tr.__dict__, "time": at(max(0, (index - 1) // transitions_per_task))})
        for index, tr in enumerate(b.transitions)
    ]
    rows = [aggregate.FragmentationRow(at(i), 100, 1000, 0) for i in range(arrivals)]

    began = time.monotonic()
    metrics = aggregate.compute_experiment_metrics(stamped, rows, submission_point_percent=100)

    assert time.monotonic() - began < 5
    assert metrics.point.fragmentation_rate == pytest.approx(0.1)


def test_compute_experiment_metrics_has_no_point_metric_when_no_time_is_within_a_percent_of_the_percent() -> None:
    b = _jumping_around_100_percent([(0, "900", "100"), (5, "200", "100")])

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point is None


def _arriving_around_100_percent_with_changing_state() -> RecordBuilder:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"gpu#0": "1000"})
    b.register_node(0, "node-2", {"gpu#0": "1000"})
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})
    b.create_task(5, "task-2", "instance-2", gpu_shares=["992"])
    b.complete(8, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})
    b.bind(9, "task-2", "instance-2", "node-1", {"gpu#0": "992"})
    b.create_task(10, "task-3", "instance-3", gpu_shares=["8"])
    b.bind(10, "task-3", "instance-3", "node-2", {"gpu#0": "8"})
    b.complete(12, "task-3", "instance-3", "node-2", {"gpu#0": "8"})
    b.create_task(15, "task-4", "instance-4", gpu_shares=["4"])
    b.create_task(20, "task-5", "instance-5", gpu_shares=["200"])
    return b


def test_compute_experiment_metrics_averages_every_point_metric_over_the_times_that_round_to_the_percent() -> None:
    rows = [_frag_row(0, 500, 1000, 0), _frag_row(7, 100, 1000, 0), _frag_row(12, 400, 1000, 0)]

    metrics = aggregate.compute_experiment_metrics(
        _arriving_around_100_percent_with_changing_state().transitions, rows, submission_point_percent=100
    )

    assert metrics.point.unallocatable_gpu_fraction == pytest.approx((0.5 + 0.5 + 0.504) / 3)
    assert metrics.point.used_node_count == pytest.approx((1 + 2 + 1) / 3)
    assert metrics.point.waiting_task_count == pytest.approx((1 + 0 + 1) / 3)
    assert metrics.point.completed_task_count == pytest.approx((0 + 1 + 2) / 3)
    assert metrics.point.fragmentation_rate == pytest.approx((0.5 + 0.1 + 0.4) / 3)


def test_compute_experiment_metrics_sums_the_shares_of_a_task_that_asks_for_several_gpus() -> None:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"gpu#0": "1000", "gpu#1": "1000"})
    b.create_task(0, "task-1", "instance-1", gpu_shares=["500", "500"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "500", "gpu#1": "500"})
    b.create_task(10, "task-2", "instance-2", gpu_shares=["1000"])

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.unallocatable_gpu_fraction == pytest.approx(0.5)


def test_compute_experiment_metrics_takes_the_point_from_the_percent_of_the_capacity() -> None:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["500"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "500"})
    b.create_task(5, "task-2", "instance-2", gpu_shares=["500"])
    b.bind(7, "task-2", "instance-2", "node-2", {"gpu#0": "500"})
    b.create_task(10, "task-3", "instance-3", gpu_shares=["1000"])

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=50)

    assert metrics.point.unallocatable_gpu_fraction == pytest.approx(0.75)


def test_compute_experiment_metrics_counts_the_used_nodes_after_every_transition_of_the_time_of_the_point() -> None:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})
    b.create_task(5, "task-2", "instance-2", gpu_shares=["1000"])
    b.bind(5, "task-2", "instance-2", "node-2", {"gpu#0": "1000"})
    b.complete(20, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.used_node_count == 2


def test_compute_experiment_metrics_counts_the_tasks_waiting_at_the_point() -> None:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})
    b.create_task(3, "task-2", "instance-2", gpu_shares=["500"])
    b.create_task(5, "task-3", "instance-3", gpu_shares=["500"])
    b.bind(8, "task-2", "instance-2", "node-2", {"gpu#0": "500"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.waiting_task_count == 2


def test_compute_experiment_metrics_does_not_count_a_rejected_task_as_waiting() -> None:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})
    b.create_task(3, "task-2", "instance-2", gpu_shares=["500"])
    b.create_task(5, "task-3", "instance-3", gpu_shares=["500"])
    b.reject(5, "task-3", "instance-3")
    b.bind(8, "task-2", "instance-2", "node-2", {"gpu#0": "500"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.waiting_task_count == 1


def test_compute_experiment_metrics_keeps_a_task_waiting_when_a_reject_line_is_not_about_its_status() -> None:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})
    b.create_task(3, "task-2", "instance-2", gpu_shares=["500"])
    b.create_task(5, "task-3", "instance-3", gpu_shares=["500"])
    b._write(5, "reject", "instance-3", task_id="task-3", state="assigned_node", before=None, after=None)
    b.bind(8, "task-2", "instance-2", "node-2", {"gpu#0": "500"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.waiting_task_count == 2


def test_compute_experiment_metrics_unplaceable_free_stops_once_the_waiting_task_is_rejected() -> None:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "5"})
    b.register_node(0, "node-2", {"cpu": "5"})
    b.create_task(0, "task-1", "instance-1", cpu="8")
    b.reject(5, "task-1", "instance-1")
    b.create_task(20, "task-2", "instance-2", cpu="0")  # 投入期間の終わり

    metrics = aggregate.compute_experiment_metrics(b.transitions, [])

    assert metrics.unplaceable_free["cpu"] == pytest.approx(50.0)


def test_compute_experiment_metrics_counts_the_tasks_completed_up_to_and_including_the_time_of_the_point() -> None:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})
    b.complete(2, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})
    b.create_task(5, "task-2", "instance-2", gpu_shares=["1000"])
    b.bind(5, "task-2", "instance-2", "node-2", {"gpu#0": "1000"})
    b.complete(5, "task-2", "instance-2", "node-2", {"gpu#0": "1000"})
    b.create_task(6, "task-3", "instance-3", gpu_shares=["500"])
    b.bind(6, "task-3", "instance-3", "node-1", {"gpu#0": "500"})
    b.complete(8, "task-3", "instance-3", "node-1", {"gpu#0": "500"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.completed_task_count == 2


def _point_at_five_seconds() -> RecordBuilder:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.create_task(5, "task-2", "instance-2", gpu_shares=["1000"])
    return b


def test_compute_experiment_metrics_reads_the_fragmentation_rate_from_the_row_of_the_time_of_the_point() -> None:
    rows = [_frag_row(0, 500, 1000, 0), _frag_row(5, 100, 400, 0), _frag_row(9, 300, 300, 0)]

    metrics = aggregate.compute_experiment_metrics(_point_at_five_seconds().transitions, rows, submission_point_percent=100)

    assert metrics.point.fragmentation_rate == pytest.approx(0.25)


def test_compute_experiment_metrics_reads_the_fragmentation_rate_from_the_nearest_row_before_the_point_when_the_time_has_none() -> None:
    rows = [_frag_row(0, 500, 1000, 0), _frag_row(3, 200, 800, 0), _frag_row(9, 300, 300, 0)]

    metrics = aggregate.compute_experiment_metrics(_point_at_five_seconds().transitions, rows, submission_point_percent=100)

    assert metrics.point.fragmentation_rate == pytest.approx(0.25)


def test_compute_experiment_metrics_counts_the_fragmentation_rate_at_the_point_as_zero_when_no_gpu_is_free() -> None:
    rows = [_frag_row(0, 500, 1000, 0), _frag_row(5, 0, 0, 0)]

    metrics = aggregate.compute_experiment_metrics(_point_at_five_seconds().transitions, rows, submission_point_percent=100)

    assert metrics.point.fragmentation_rate == 0.0


def test_compute_experiment_metrics_has_no_point_metric_when_the_requested_gpus_never_reach_the_percent() -> None:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})

    metrics = aggregate.compute_experiment_metrics(b.transitions, [_frag_row(0, 0, 1000, 0)], submission_point_percent=100)

    assert metrics.point is None


def test_compute_experiment_metrics_has_no_point_metric_without_a_percent() -> None:
    metrics = aggregate.compute_experiment_metrics(_point_at_five_seconds().transitions, [_frag_row(5, 0, 1000, 0)])

    assert metrics.point is None


def test_compute_experiment_metrics_has_no_point_fragmentation_rate_without_a_row_at_or_before_the_point() -> None:
    metrics = aggregate.compute_experiment_metrics(
        _point_at_five_seconds().transitions, [_frag_row(9, 300, 300, 0)], submission_point_percent=100
    )

    assert metrics.point.fragmentation_rate is None
    assert metrics.point.used_node_count == 0


def test_compute_experiment_metrics_has_no_point_metric_when_no_node_has_a_gpu() -> None:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"cpu": "10"})
    b.create_task(0, "task-1", "instance-1", gpu_shares=["500"])

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point is None


def _devices_cluster_record() -> RecordBuilder:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"gpu#0": "1000"})
    b.create_task(0, "task-1", "instance-1", request_detail={"gpu": 1, "fpga": 1})
    return b


def test_compute_experiment_metrics_reads_a_record_whose_gpu_request_detail_is_a_device_count_when_no_percent_is_given() -> None:
    metrics = aggregate.compute_experiment_metrics(_devices_cluster_record().transitions, [])

    assert metrics.point is None


def test_compute_experiment_metrics_fails_naming_the_task_whose_gpu_request_detail_has_no_shares_when_a_percent_is_given() -> None:
    with pytest.raises(ValueError, match="task-1"):
        aggregate.compute_experiment_metrics(_devices_cluster_record().transitions, [], submission_point_percent=100)


# --- run: schedulers and iterations of any number, the report ---


def _run_texts(*runs: tuple[str, int, int]) -> list[tuple[Path, str]]:
    """The records of runs, each (scheduler profile, iteration, second at which its one Pod
    is placed). A Pod created at second 0 and placed at second N waited N seconds."""
    texts = []
    for profile, iteration, placed_at in runs:
        b = RecordBuilder()
        b.create_task(0, "task-1", "instance-1")
        b.create_task(10, "task-2", "instance-2")
        b.bind(placed_at, "task-1", "instance-1", "node-1", {"cpu": "1"})
        texts.append((Path(f"{profile}-{iteration}.jsonl"), _run_record_text(profile, 1.0, b, iteration=iteration)))
    return texts


def _report_of(texts: list[tuple[Path, str]], *extra_args: str) -> str:
    writer = FakeReportWriter()
    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", *extra_args],
        read_record_texts=lambda _: texts,
        writer_factory=lambda _: writer,
    )
    assert code == 0
    return writer.texts["report.md"]


def test_run_gives_the_metrics_of_every_scheduler_and_iteration_and_the_difference_between_schedulers() -> None:
    # FGD's Pod waits 5 seconds and Tetris's 2, in both of two iterations.
    texts = _run_texts(("FGD", 0, 5), ("FGD", 1, 5), ("Tetris", 0, 2), ("Tetris", 1, 2))

    report = _report_of(texts)

    header = next(line for line in report.splitlines() if line.startswith("| 指標 | 出どころ |"))
    assert [c.strip() for c in header.strip("|").split("|")[2:]] == ["FGD #0", "FGD #1", "Tetris #0", "Tetris #1"]
    waits = next(line for line in report.splitlines() if line.startswith("| 待機時間(秒)"))
    assert [c.strip() for c in waits.strip("|").split("|")[2:]] == ["5.0000", "5.0000", "2.0000", "2.0000"]
    differences = report.split("## スケジューラの間の差")[1]
    assert "FGD − Tetris" in differences
    # Two iterations give a confidence interval of the difference (here it has no spread).
    assert "[3.0000, 3.0000]" in differences


def _environment_texts(*runs: tuple[str, str, int]) -> list[tuple[Path, str]]:
    texts = []
    for environment, profile, placed_at in runs:
        b = RecordBuilder()
        b.create_task(0, "task-1", "instance-1")
        b.create_task(10, "task-2", "instance-2")
        b.bind(placed_at, "task-1", "instance-1", "node-1", {"cpu": "1"})
        texts.append((Path(f"{environment}-{profile}.jsonl"), _run_record_text(profile, 1.0, b, environment=environment)))
    return texts


def _table_values(report: str, label: str) -> list[str]:
    line = next(line for line in report.split("## スケジューラの間の差")[0].splitlines() if line.startswith(f"| {label} |"))
    return [c.strip() for c in line.strip("|").split("|")[2:]]


_TWO_ENVIRONMENTS = (
    ("original-simulator", "FGD", 4),
    ("original-simulator", "NameOrder", 1),
    ("evaluator", "FGD", 5),
    ("evaluator", "NameOrder", 3),
)


def test_run_keeps_the_records_of_the_same_scheduler_and_iteration_apart_when_they_come_from_different_environments() -> None:
    report = _report_of(_environment_texts(*_TWO_ENVIRONMENTS))

    header = next(line for line in report.splitlines() if line.startswith("| 指標 | 出どころ |"))
    assert [c.strip() for c in header.strip("|").split("|")[2:]] == [
        "evaluator FGD #0",
        "evaluator NameOrder #0",
        "original-simulator FGD #0",
        "original-simulator NameOrder #0",
    ]
    assert _table_values(report, "待機時間(秒)") == ["5.0000", "3.0000", "4.0000", "1.0000"]


def test_run_gives_the_difference_between_the_schedulers_in_each_environment() -> None:
    report = _report_of(_environment_texts(*_TWO_ENVIRONMENTS))

    differences = report.split("## スケジューラの間の差")[1]
    evaluator = differences.split("### evaluator: FGD − NameOrder")[1].split("### original-simulator")[0]
    original = differences.split("### original-simulator: FGD − NameOrder")[1]
    assert "| 待機時間(秒) | 2.0000 |" in evaluator
    assert "| 待機時間(秒) | 3.0000 |" in original


def test_run_says_a_comparison_in_each_environment(tmp_path: Path) -> None:
    report_text = _write_report_text(tmp_path / "report.json", comparisons={"items": [_comparison(left="FGD", right="NameOrder")]})

    report = _report_of(_environment_texts(*_TWO_ENVIRONMENTS), "--report-text", str(report_text))

    assert "- P1（evaluator）: c — 差 2.0000（NameOrderの方が小さい）" in report
    assert "- P1（original-simulator）: c — 差 3.0000（NameOrderの方が小さい）" in report


def test_run_fails_when_two_records_are_the_same_scheduler_iteration_and_environment(capsys: pytest.CaptureFixture[str]) -> None:
    texts = _environment_texts(("evaluator", "FGD", 4), ("evaluator", "FGD", 5))

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused"],
        read_record_texts=lambda _: texts,
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1
    assert "evaluator" in capsys.readouterr().err


def test_run_pairs_the_iterations_by_their_number_whatever_order_the_records_come_in() -> None:
    # Paired by number, the differences are 3 (iteration 0: 5 - 2) and 6 (iteration 1: 10 - 4).
    # FGD comes as iterations 1, 0 and Tetris as 0, 1, so pairs by position in the order given
    # would be 8 (10 - 2) and 1 (5 - 4), both outside [3, 6].
    texts = _run_texts(("FGD", 1, 10), ("FGD", 0, 5), ("Tetris", 0, 2), ("Tetris", 1, 4))

    report = _report_of(texts)

    differences = report.split("## スケジューラの間の差")[1]
    line = next(line for line in differences.splitlines() if line.startswith("| 待機時間(秒)"))
    low, high = (float(v) for v in line.split("[")[1].split("]")[0].split(","))
    assert 3.0 <= low <= high <= 6.0
    assert high > low


def test_run_gives_the_difference_itself_when_each_scheduler_ran_once() -> None:
    texts = _run_texts(("FGD", 0, 5), ("Tetris", 0, 2))

    report = _report_of(texts)

    differences = report.split("## スケジューラの間の差")[1]
    assert "| 待機時間(秒) | 3.0000 |" in differences


def test_run_gives_the_difference_of_every_pair_of_three_schedulers() -> None:
    texts = _run_texts(("A", 0, 1), ("B", 0, 3), ("C", 0, 7))

    report = _report_of(texts)

    differences = report.split("## スケジューラの間の差")[1]
    assert "| 待機時間(秒) | -2.0000 |" in differences.split("### A − C")[0]  # A − B
    assert "### A − C" in differences and "### B − C" in differences
    assert "| 待機時間(秒) | -6.0000 |" in differences.split("### A − C")[1].split("### B − C")[0]
    assert "| 待機時間(秒) | -4.0000 |" in differences.split("### B − C")[1]


def test_run_takes_the_difference_over_the_iterations_both_schedulers_have() -> None:
    # FGD ran iterations 0 and 1, Tetris only iteration 1: the difference is of iteration 1 alone.
    texts = _run_texts(("FGD", 0, 9), ("FGD", 1, 5), ("Tetris", 1, 2))

    report = _report_of(texts)

    assert "| 待機時間(秒) | 3.0000 |" in report.split("## スケジューラの間の差")[1]


def test_run_gives_no_difference_when_only_one_scheduler_ran() -> None:
    texts = _run_texts(("FGD", 0, 5))

    report = _report_of(texts)

    assert "FGD #0" in report
    assert "−" not in report.split("## スケジューラの間の差")[1]


def test_run_fails_when_two_records_are_of_the_same_scheduler_and_iteration(capsys: pytest.CaptureFixture[str]) -> None:
    texts = _run_texts(("FGD", 0, 5), ("FGD", 0, 6))

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused"],
        read_record_texts=lambda _: texts,
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1
    assert "FGD" in capsys.readouterr().err


# --- run: the text of the report comes from the experiment ---


def _write_report_text(path: Path, **overrides) -> Path:
    text = {
        "title": "試験の報告",
        "metric_origins": {"wait_time_mean": "試験の出どころ"},
        "comparisons": {
            "intro": "流す前に書いた予測。",
            "items": [
                {"id": "P1", "metric": "wait_time_mean", "left": "FGD", "right": "Tetris", "claim": "待機時間はTetrisの方が短い"},
                {"id": "P2", "metric": "makespan", "left": "FGD", "right": "Tetris", "claim": "makespanには差が出ない"},
            ],
            "note": "判定はしない。",
        },
        "limitations": ["縮めたクラスタで動かした。", "GPU以外は求めていない。"],
    }
    text.update(overrides)
    path.write_text(json.dumps(text, ensure_ascii=False), encoding="utf-8")
    return path


def test_run_takes_the_title_the_origins_the_comparisons_and_the_limitations_from_the_report_text(tmp_path: Path) -> None:
    report_text = _write_report_text(tmp_path / "report.json")
    texts = _run_texts(("FGD", 0, 5), ("Tetris", 0, 2))

    report = _report_of(texts, "--report-text", str(report_text))

    assert report.startswith("# 試験の報告")
    waits = next(line for line in report.splitlines() if line.startswith("| 待機時間(秒)"))
    assert "試験の出どころ" in waits
    section = report.split("## 比べる向きと予測")[1].split("## 結果の限界")[0]
    assert "流す前に書いた予測。" in section
    assert "- P1: 待機時間はTetrisの方が短い — 差 3.0000（Tetrisの方が小さい）" in section
    assert "判定はしない。" in section
    limitations = report.split("## 結果の限界")[1]
    assert "- 縮めたクラスタで動かした。" in limitations and "- GPU以外は求めていない。" in limitations


def test_run_says_a_comparison_is_not_available_when_its_metric_could_not_be_computed(tmp_path: Path) -> None:
    report_text = _write_report_text(tmp_path / "report.json")
    texts = _run_texts(("FGD", 0, 5), ("Tetris", 0, 2))

    report = _report_of(texts, "--report-text", str(report_text))

    # No Pod ever completed, so there is no makespan to compare.
    assert "- P2: makespanには差が出ない — n/a" in report


def test_run_says_the_direction_of_a_comparison_by_the_scheduler_it_names(tmp_path: Path) -> None:
    report_text = _write_report_text(tmp_path / "report.json")
    texts = _run_texts(("FGD", 0, 2), ("Tetris", 0, 5))

    report = _report_of(texts, "--report-text", str(report_text))

    assert "- P1: 待機時間はTetrisの方が短い — 差 -3.0000（FGDの方が小さい）" in report


def test_run_writes_a_report_without_comparisons_when_no_report_text_is_given() -> None:
    texts = _run_texts(("FGD", 0, 5), ("Tetris", 0, 2))

    report = _report_of(texts)

    assert "## 比べる向きと予測" not in report and "## 結果の限界" not in report
    assert "## 指標" in report


@pytest.mark.parametrize(
    "content",
    [
        "not json",
        json.dumps({"metric_origins": {}}),
        json.dumps({"title": "t", "comparisons": {"items": [{"id": "P1"}]}}),
    ],
)
def test_run_fails_when_the_report_text_is_not_one_the_report_can_use(
    tmp_path: Path, content: str, capsys: pytest.CaptureFixture[str]
) -> None:
    report_text = tmp_path / "report.json"
    report_text.write_text(content, encoding="utf-8")

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--report-text", str(report_text)],
        read_record_texts=lambda _: _run_texts(("FGD", 0, 5)),
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1
    assert str(report_text) in capsys.readouterr().err


def _comparison(**overrides) -> dict:
    item = {"id": "P1", "metric": "wait_time_mean", "left": "FGD", "right": "Tetris", "claim": "c"}
    item.update(overrides)
    return item


@pytest.mark.parametrize(
    "report_text",
    [
        {"title": "t", "comparisons": {"items": [_comparison(metric="wait_time")]}},
        {"title": "t", "metric_origins": {"fragmentation": "FGDの論文"}},
        {"title": "t", "metric_origins": {"unplaceable_free:cpu": "共通"}},
        {"title": "t", "comparisons": {"items": [_comparison(metric="unplaceable_free")]}},
        {"title": "t", "comparisons": {"items": [_comparison(metric="unplaceable_free:")]}},
        {"title": "t", "comparisons": {"intro": 3, "items": []}},
        {"title": "t", "comparisons": {"note": ["a"], "items": []}},
        {"title": "t", "predictions": {"items": [_comparison()]}},
    ],
    ids=[
        "unknown metric of a comparison",
        "unknown metric of an origin",
        "an origin names one resource of unplaceable_free",
        "a comparison names unplaceable_free without a resource",
        "a comparison names unplaceable_free with an empty resource",
        "intro is not a string",
        "note is not a string",
        "the old key predictions is used",
    ],
)
def test_run_fails_when_the_report_text_names_a_metric_that_does_not_exist_or_has_text_of_the_wrong_type(
    tmp_path: Path, report_text: dict, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "report.json"
    path.write_text(json.dumps(report_text), encoding="utf-8")

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--report-text", str(path)],
        read_record_texts=lambda _: _run_texts(("FGD", 0, 5), ("Tetris", 0, 2)),
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1
    assert str(path) in capsys.readouterr().err


def test_run_says_a_comparison_names_a_scheduler_that_has_no_record(tmp_path: Path) -> None:
    path = tmp_path / "report.json"
    path.write_text(json.dumps({"title": "t", "comparisons": {"items": [_comparison(right="Nope")]}}), encoding="utf-8")

    report = _report_of(_run_texts(("FGD", 0, 5), ("Tetris", 0, 2)), "--report-text", str(path))

    assert "Nope の記録が無い" in report
    assert "求まらなかった" not in report


def test_run_says_a_comparison_names_a_resource_of_unplaceable_free_that_no_record_has(tmp_path: Path) -> None:
    path = tmp_path / "report.json"
    path.write_text(json.dumps({"title": "t", "comparisons": {"items": [_comparison(metric="unplaceable_free:fpga")]}}), encoding="utf-8")

    report = _report_of(_run_texts(("FGD", 0, 5), ("Tetris", 0, 2)), "--report-text", str(path))

    assert "- P1: c — n/a（fpga がどの記録にも無い）" in report
    assert "求まらなかった" not in report


def test_run_gives_the_difference_of_a_comparison_on_one_resource_of_unplaceable_free(tmp_path: Path) -> None:
    path = tmp_path / "report.json"
    path.write_text(json.dumps({"title": "t", "comparisons": {"items": [_comparison(metric="unplaceable_free:cpu")]}}), encoding="utf-8")

    report = _report_of(_run_texts(("FGD", 0, 5), ("Tetris", 0, 2)), "--report-text", str(path))

    # Both records leave 0 cpu unplaceable; the point is that the comparison reaches its row.
    assert "- P1: c — 差 0.0000（差が無い）" in report


def test_run_fails_when_the_report_text_does_not_exist(tmp_path: Path) -> None:
    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--report-text", str(tmp_path / "missing.json")],
        read_record_texts=lambda _: _run_texts(("FGD", 0, 5)),
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1


# --- run: the metrics at the time the requested GPUs reach X% of the capacity ---


def _point_run_text(profile: str, *, second_task_placed: bool) -> tuple[Path, str]:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "1000"})
    b.create_task(5, "task-2", "instance-2", gpu_shares=["1000"])
    if second_task_placed:
        b.bind(5, "task-2", "instance-2", "node-2", {"gpu#0": "1000"})
    return Path(f"{profile}-0.jsonl"), _run_record_text(profile, 1.0, b)


def _point_run_texts() -> list[tuple[Path, str]]:
    return [_point_run_text("FGD", second_task_placed=True), _point_run_text("Tetris", second_task_placed=False)]


def _write_point_report_text(path: Path, **overrides) -> Path:
    text = {
        "title": "時点の試験",
        "metric_origins": {"point_unallocatable_gpu_fraction": "試験の論文", "wait_time_mean": "共通"},
        "submission_point_percent": 100,
    }
    text.update(overrides)
    path.write_text(json.dumps(text, ensure_ascii=False), encoding="utf-8")
    return path


def _table_row(report: str, label: str) -> list[str]:
    line = next(line for line in report.split("## スケジューラの間の差")[0].splitlines() if line.startswith(f"| {label} |"))
    return [c.strip() for c in line.strip("|").split("|")]


def test_run_puts_the_metrics_at_the_point_of_the_percent_the_report_text_names_in_the_table(tmp_path: Path) -> None:
    report_text = _write_point_report_text(tmp_path / "report.json")

    report = _report_of(_point_run_texts(), "--report-text", str(report_text))

    assert _table_row(report, "投入量 100% の時点の割り当てられないGPUの割合") == [
        "投入量 100% の時点の割り当てられないGPUの割合",
        "試験の論文",
        "0.0000",
        "0.5000",
    ]
    assert _table_row(report, "投入量 100% の時点の使われたノードの数")[2:] == ["2.0000", "1.0000"]
    assert _table_row(report, "投入量 100% の時点の待っているタスクの数")[2:] == ["0.0000", "1.0000"]
    assert _table_row(report, "投入量 100% の時点までに完了したタスクの数")[2:] == ["0.0000", "0.0000"]


def test_run_gives_the_difference_of_the_metrics_at_the_point_between_the_schedulers(tmp_path: Path) -> None:
    report_text = _write_point_report_text(tmp_path / "report.json")

    report = _report_of(_point_run_texts(), "--report-text", str(report_text))

    differences = report.split("## スケジューラの間の差")[1]
    row = next(line for line in differences.splitlines() if line.startswith("| 投入量 100% の時点の割り当てられないGPUの割合 |"))
    assert row == "| 投入量 100% の時点の割り当てられないGPUの割合 | -0.5000 |"


def test_run_says_the_direction_of_a_comparison_on_a_metric_at_the_point(tmp_path: Path) -> None:
    report_text = _write_point_report_text(
        tmp_path / "report.json",
        comparisons={"items": [_comparison(metric="point_unallocatable_gpu_fraction", claim="割り当てられないGPUの割合はFGDの方が小さい")]},
    )

    report = _report_of(_point_run_texts(), "--report-text", str(report_text))

    assert "- P1: 割り当てられないGPUの割合はFGDの方が小さい — 差 -0.5000（FGDの方が小さい）" in report


def test_run_leaves_the_metrics_at_the_point_out_of_a_report_whose_text_names_no_percent(tmp_path: Path) -> None:
    report_text = _write_point_report_text(tmp_path / "report.json")
    text = json.loads(report_text.read_text(encoding="utf-8"))
    del text["submission_point_percent"]
    report_text.write_text(json.dumps(text, ensure_ascii=False), encoding="utf-8")

    report = _report_of(_point_run_texts(), "--report-text", str(report_text))

    assert "投入量" not in report


def test_run_says_a_comparison_on_a_metric_at_the_point_is_not_available_when_the_report_text_names_no_percent(tmp_path: Path) -> None:
    path = tmp_path / "report.json"
    path.write_text(
        json.dumps({"title": "t", "comparisons": {"items": [_comparison(metric="point_used_node_count")]}}),
        encoding="utf-8",
    )

    report = _report_of(_point_run_texts(), "--report-text", str(path))

    assert "- P1: c — n/a（報告の文章に submission_point_percent が無いので、この指標は求めていない）" in report


def test_run_puts_only_the_metrics_the_report_text_lists_in_the_table_and_the_differences(tmp_path: Path) -> None:
    report_text = _write_point_report_text(tmp_path / "report.json", metrics=["point_used_node_count", "wait_time_mean"])

    report = _report_of(_point_run_texts(), "--report-text", str(report_text))

    shown = [line.split("|")[1].strip() for line in report.splitlines() if line.startswith("| ") and not line.startswith(("| 指標", "| ---"))]
    assert shown == [
        "投入量 100% の時点の使われたノードの数",
        "待機時間(秒)",
        "投入量 100% の時点の使われたノードの数",
        "待機時間(秒)",
    ]


def test_run_puts_every_resource_of_unplaceable_free_in_the_report_when_the_list_names_it(tmp_path: Path) -> None:
    report_text = _write_point_report_text(tmp_path / "report.json", metrics=["unplaceable_free"])

    report = _report_of(_point_run_texts(), "--report-text", str(report_text))

    assert "| 置けない空き資源の量:cpu(資源の量×秒) |" in report
    assert "| 待機時間(秒) |" not in report


def test_run_still_gives_the_difference_of_a_comparison_on_a_metric_the_list_leaves_out(tmp_path: Path) -> None:
    report_text = _write_point_report_text(
        tmp_path / "report.json",
        metrics=["point_used_node_count"],
        comparisons={"items": [_comparison(metric="point_waiting_task_count", claim="待つタスクはFGDの方が少ない")]},
    )

    report = _report_of(_point_run_texts(), "--report-text", str(report_text))

    assert "- P1: 待つタスクはFGDの方が少ない — 差 -1.0000（FGDの方が小さい）" in report


@pytest.mark.parametrize(
    "overrides",
    [
        {"metrics": ["point_used_node_count", "wait_time"]},
        {"metrics": "point_used_node_count"},
        {"metrics": [3]},
        {"submission_point_percent": "100"},
        {"submission_point_percent": True},
        {"submission_point_percent": 0},
        {"submission_point_percent": -50},
        {"submission_point_percent": float("inf")},
    ],
    ids=[
        "a metric the report does not have",
        "metrics is not a list",
        "metrics has a number",
        "the percent is a string",
        "the percent is a boolean",
        "the percent is zero",
        "the percent is negative",
        "the percent is infinite",
    ],
)
def test_run_fails_when_the_report_text_has_a_list_of_metrics_or_a_percent_the_report_cannot_use(
    tmp_path: Path, overrides: dict, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _write_point_report_text(tmp_path / "report.json", **overrides)

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--report-text", str(path)],
        read_record_texts=lambda _: _point_run_texts(),
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1
    assert str(path) in capsys.readouterr().err


def test_run_warns_that_the_fragmentation_rate_at_the_point_is_not_available_without_a_series_directory(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report_text = _write_point_report_text(tmp_path / "report.json")

    _report_of(_point_run_texts(), "--report-text", str(report_text))

    assert "point_fragmentation_rate" in capsys.readouterr().err


def test_compute_experiment_metrics_counts_only_the_capacity_of_the_nodes_registered_by_the_time_of_the_point() -> None:
    b = RecordBuilder()
    b.register_node(0, "node-1", {"gpu#0": "1000"})
    b.create_task(0, "task-1", "instance-1", gpu_shares=["500"])
    b.bind(0, "task-1", "instance-1", "node-1", {"gpu#0": "500"})
    b.register_node(5, "node-2", {"gpu#0": "1000"})
    b.create_task(10, "task-2", "instance-2", gpu_shares=["1500"])

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.unallocatable_gpu_fraction == pytest.approx(0.75)


def test_compute_experiment_metrics_does_not_move_the_point_for_a_task_that_asks_for_no_gpu() -> None:
    b = _two_gpu_cluster()
    b.create_task(0, "task-1", "instance-1", gpu_shares=["1000"])
    b.create_task(3, "task-2", "instance-2")
    b.create_task(4, "task-3", "instance-3", request_detail={})
    b.create_task(10, "task-4", "instance-4", gpu_shares=["1000"])

    metrics = aggregate.compute_experiment_metrics(b.transitions, [], submission_point_percent=100)

    assert metrics.point.waiting_task_count == 4


# --- run: the fragmentation series of each record ---


def _write_series(dir_path: Path, stem: str, rows: list[tuple[str, float, float, float]]) -> None:
    dir_path.mkdir(parents=True, exist_ok=True)
    lines = ["time,fragmentation_amount_milli,gpu_free_milli,pending_gpu_request_milli"]
    lines += [f"{t},{a},{f},{p}" for t, a, f, p in rows]
    (dir_path / f"{stem}.csv").write_text("\n".join(lines) + "\n")


def test_run_pairs_each_records_series_by_the_name_of_the_record_file(tmp_path: Path) -> None:
    texts = _run_texts(("FGD", 0, 5), ("Tetris", 0, 2))
    series_dir = tmp_path / "series"
    _write_series(series_dir, "FGD-0", [("2024-01-01T00:00:00.000000000Z", 500, 1000, 0)])
    _write_series(series_dir, "Tetris-0", [("2024-01-01T00:00:00.000000000Z", 100, 1000, 0)])

    report = _report_of(texts, "--fragmentation-dir", str(series_dir))

    rate = next(line for line in report.splitlines() if line.startswith("| 断片化率"))
    assert [c.strip() for c in rate.strip("|").split("|")[2:]] == ["0.5000", "0.1000"]


def test_run_gives_n_a_for_the_fragmentation_without_a_series_directory(capsys: pytest.CaptureFixture[str]) -> None:
    texts = _run_texts(("FGD", 0, 5), ("Tetris", 0, 2))

    report = _report_of(texts)

    rate = next(line for line in report.splitlines() if line.startswith("| 断片化率"))
    assert [c.strip() for c in rate.strip("|").split("|")[2:]] == ["n/a", "n/a"]
    assert "--fragmentation-dir" in capsys.readouterr().err


def test_run_fails_when_a_records_series_is_missing(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    texts = _run_texts(("FGD", 0, 5), ("Tetris", 0, 2))
    series_dir = tmp_path / "series"
    _write_series(series_dir, "FGD-0", [("2024-01-01T00:00:00.000000000Z", 500, 1000, 0)])

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--fragmentation-dir", str(series_dir)],
        read_record_texts=lambda _: texts,
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1
    assert "Tetris-0.csv" in capsys.readouterr().err


@pytest.mark.parametrize(
    "content",
    [
        "not,the,right,columns\n1,2,3,4\n",
        "time,fragmentation_amount_milli,gpu_free_milli,pending_gpu_request_milli\n2024-01-01T00:00:00.000000000Z,500\n",
        "time,fragmentation_amount_milli,gpu_free_milli,pending_gpu_request_milli\n2024-01-01T00:00:00.000000000Z,a,b,c\n",
    ],
)
def test_run_fails_when_a_series_is_not_one_the_report_can_read(tmp_path: Path, content: str, capsys: pytest.CaptureFixture[str]) -> None:
    texts = _run_texts(("FGD", 0, 5))
    series_dir = tmp_path / "series"
    series_dir.mkdir()
    (series_dir / "FGD-0.csv").write_text(content)

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--fragmentation-dir", str(series_dir)],
        read_record_texts=lambda _: texts,
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1
    assert "FGD-0.csv" in capsys.readouterr().err


# --- run: real folders ---


@pytest.mark.integration
def test_run_writes_the_report_to_a_real_output_dir_from_real_records_and_series(tmp_path: Path) -> None:
    records_dir = tmp_path / "records"
    records_dir.mkdir()
    series_dir = tmp_path / "series"
    output_dir = tmp_path / "out"
    for profile, iteration, placed_at in [("FGD", 0, 5), ("FGD", 1, 5), ("Tetris", 0, 2), ("Tetris", 1, 2)]:
        b = RecordBuilder()
        b.create_task(0, "task-1", "instance-1")
        b.create_task(10, "task-2", "instance-2")
        b.bind(placed_at, "task-1", "instance-1", "node-1", {"cpu": "1"})
        stem = f"{profile}-{iteration}"
        (records_dir / f"{stem}.jsonl").write_text(_run_record_text(profile, 1.0, b, iteration=iteration))
        _write_series(series_dir, stem, [("2024-01-01T00:00:00.000000000Z", 500, 1000, 0)])
    report_text = _write_report_text(tmp_path / "report.json")

    code = aggregate.run(
        [
            "--records-dir", str(records_dir),
            "--output-dir", str(output_dir),
            "--fragmentation-dir", str(series_dir),
            "--report-text", str(report_text),
        ]
    )  # fmt: skip

    assert code == 0
    report = (output_dir / "report.md").read_text(encoding="utf-8")
    assert "FGD #1" in report and "Tetris #1" in report
    assert "## 比べる向きと予測" in report


def _machine_report(tmp_path: Path, machine_text: str | bytes | None) -> tuple[int, Path]:
    records_dir = tmp_path / "records"
    records_dir.mkdir()
    output_dir = tmp_path / "out"
    b = RecordBuilder()
    b.create_task(0, "task-1", "instance-1")
    (records_dir / "FGD-0.jsonl").write_text(_run_record_text("FGD", 1.0, b))
    if isinstance(machine_text, str):
        (records_dir / "machine.txt").write_text(machine_text, encoding="utf-8")
    elif machine_text is not None:
        (records_dir / "machine.txt").write_bytes(machine_text)
    report_text = _write_report_text(tmp_path / "report.json")
    code = aggregate.run(["--records-dir", str(records_dir), "--output-dir", str(output_dir), "--report-text", str(report_text)])
    return code, output_dir / "report.md"


@pytest.mark.integration
def test_run_puts_the_machine_the_records_were_run_on_right_after_the_title(tmp_path: Path) -> None:
    code, report_path = _machine_report(tmp_path, "cpu: Apple M1\nuname: Darwin 27.2.0 arm64\n")

    assert code == 0
    report = report_path.read_text(encoding="utf-8")
    assert report.startswith("# 試験の報告\n\n## 流した計算機\n\n```text\ncpu: Apple M1\nuname: Darwin 27.2.0 arm64\n```\n")


@pytest.mark.integration
def test_run_fails_without_writing_the_report_when_machine_txt_is_not_utf8(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, report_path = _machine_report(tmp_path, b"\xff\xfe")

    assert code == 1
    assert not report_path.exists()
    assert "machine.txt" in capsys.readouterr().err


@pytest.mark.integration
def test_run_warns_and_leaves_out_the_machine_section_when_there_is_no_machine_txt(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, report_path = _machine_report(tmp_path, None)

    assert code == 0
    assert "流した計算機" not in report_path.read_text(encoding="utf-8")
    assert "warning: no machine.txt under" in capsys.readouterr().err


@pytest.mark.integration
@pytest.mark.parametrize("machine_text", ["", " \n\t\n"], ids=["empty", "whitespace_only"])
def test_run_warns_and_leaves_out_the_machine_section_when_machine_txt_has_no_text(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], machine_text: str
) -> None:
    code, report_path = _machine_report(tmp_path, machine_text)

    assert code == 0
    assert "流した計算機" not in report_path.read_text(encoding="utf-8")
    assert "warning: no machine.txt under" in capsys.readouterr().err


@pytest.mark.integration
def test_run_fences_the_machine_with_more_backticks_than_its_text_has(tmp_path: Path) -> None:
    code, report_path = _machine_report(tmp_path, "cpu: Apple M1\n```\nnote\n")

    assert code == 0
    report = report_path.read_text(encoding="utf-8")
    assert report.startswith("# 試験の報告\n\n## 流した計算機\n\n````text\ncpu: Apple M1\n```\nnote\n````\n")


# --- run: how much worse the schedulers get when ties are split at random ---


def _tie_break_section(**overrides) -> dict:
    section = {
        "intro": "名前順の割り方をやめたときの悪化を、スケジューラごとに見る。",
        "metric": "wait_time_mean",
        "pairs": [{"name_order": "FGD", "random": "FGDRandomTieBreak"}, {"name_order": "BestFit", "random": "BestFitRandomTieBreak"}],
    }
    section.update(overrides)
    return section


def _tie_break_report_text(tmp_path: Path, **section_overrides) -> Path:
    return _write_report_text(tmp_path / "report.json", tie_break=_tie_break_section(**section_overrides))


def _tie_break_section_of(report: str) -> str:
    return report.split("## 同点を乱数で割ったときの悪化")[1].split("\n## ")[0]


def test_run_gives_each_scheduler_its_name_order_value_its_random_value_and_how_much_worse_random_is(tmp_path: Path) -> None:
    report_text = _tie_break_report_text(tmp_path)
    texts = _environment_texts(
        ("evaluator", "FGD", 2),
        ("evaluator", "FGDRandomTieBreak", 5),
        ("evaluator", "BestFit", 3),
        ("evaluator", "BestFitRandomTieBreak", 4),
    )

    report = _report_of(texts, "--report-text", str(report_text))

    section = _tie_break_section_of(report)
    assert "名前順の割り方をやめたときの悪化を、スケジューラごとに見る。" in section
    assert "| スケジューラ | 名前順 | 乱数 | 悪化の幅 | 同点の割合 |" in section
    assert "| FGD | 2.0000 | 5.0000 | 3.0000 |  |" in section
    assert "| BestFit | 3.0000 | 4.0000 | 1.0000 |  |" in section


def _write_tie_rates(directory: Path, environment: str, profile: str, tie_rate: str) -> None:
    (directory / environment).mkdir(parents=True, exist_ok=True)
    (directory / environment / f"{profile}.csv").write_text(
        f"scorer,placements,single_candidate_placements,tied_placements,tie_rate,median_top_scored_nodes\nFGDScore,10,0,9,{tie_rate},3\n",
        encoding="utf-8",
    )


def test_run_puts_the_tie_rate_of_the_name_order_scheduler_in_the_same_row_in_the_environment_that_has_it(tmp_path: Path) -> None:
    report_text = _tie_break_report_text(tmp_path)
    tie_rates = tmp_path / "tie-rates"
    _write_tie_rates(tie_rates, "evaluator", "FGD", "0.8906")
    texts = _environment_texts(
        ("evaluator", "FGD", 2),
        ("evaluator", "FGDRandomTieBreak", 5),
        ("evaluator", "BestFit", 3),
        ("evaluator", "BestFitRandomTieBreak", 4),
        ("original-simulator", "FGD", 1),
        ("original-simulator", "FGDRandomTieBreak", 6),
        ("original-simulator", "BestFit", 2),
        ("original-simulator", "BestFitRandomTieBreak", 3),
    )

    report = _report_of(texts, "--report-text", str(report_text), "--tie-rate-dir", str(tie_rates))

    section = _tie_break_section_of(report)
    evaluator = section.split("### evaluator")[1].split("### original-simulator")[0]
    original = section.split("### original-simulator")[1]
    assert "| FGD | 2.0000 | 5.0000 | 3.0000 | 0.8906 |" in evaluator
    assert "| BestFit | 3.0000 | 4.0000 | 1.0000 |  |" in evaluator
    assert "| FGD | 1.0000 | 6.0000 | 5.0000 |  |" in original


def test_run_says_n_a_for_a_scheduler_of_a_pair_that_has_no_record(tmp_path: Path) -> None:
    report_text = _tie_break_report_text(tmp_path)
    texts = _environment_texts(("evaluator", "FGD", 2), ("evaluator", "FGDRandomTieBreak", 5), ("evaluator", "BestFit", 3))

    report = _report_of(texts, "--report-text", str(report_text))

    section = _tie_break_section_of(report)
    assert "| FGD | 2.0000 | 5.0000 | 3.0000 |  |" in section
    assert "| BestFit | 3.0000 | n/a | n/a |  |" in section


@pytest.mark.parametrize(
    "tie_break",
    [
        "FGD",
        {"pairs": []},
        _tie_break_section(metric="wait_time"),
        _tie_break_section(metric=3),
        {"metric": "wait_time_mean"},
        _tie_break_section(pairs="FGD"),
        _tie_break_section(pairs=["FGD"]),
        _tie_break_section(pairs=[{"name_order": "FGD"}]),
        _tie_break_section(pairs=[{"name_order": "FGD", "random": 3}]),
        _tie_break_section(intro=3),
    ],
    ids=[
        "tie_break is not an object",
        "no metric",
        "unknown metric",
        "metric is not a string",
        "no pairs",
        "pairs is not a list",
        "a pair is not an object",
        "a pair has no random",
        "a pair names a scheduler that is not a string",
        "intro is not a string",
    ],
)
def test_run_fails_when_the_tie_break_of_the_report_text_is_not_one_the_report_can_use(
    tmp_path: Path, tie_break: object, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _write_report_text(tmp_path / "report.json", tie_break=tie_break)

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--report-text", str(path)],
        read_record_texts=lambda _: _run_texts(("FGD", 0, 5)),
        writer_factory=lambda _: FakeReportWriter(),
    )

    assert code == 1
    assert str(path) in capsys.readouterr().err


def test_run_says_why_the_tie_break_metric_is_n_a_when_the_report_does_not_compute_it(tmp_path: Path) -> None:
    report_text = _tie_break_report_text(tmp_path, metric="point_unallocatable_gpu_fraction")
    texts = _environment_texts(("evaluator", "FGD", 2), ("evaluator", "FGDRandomTieBreak", 5))

    report = _report_of(texts, "--report-text", str(report_text))

    section = _tie_break_section_of(report)
    assert "n/a（報告の文章に submission_point_percent が無いので、この指標は求めていない）" in section
    assert "| FGD |" not in section


@pytest.mark.parametrize(
    "content",
    [
        "scorer,placements,single_candidate_placements,tied_placements,tie_rate,median_top_scored_nodes\n",
        "scorer,placements\nFGDScore,10\n",
        "scorer,tie_rate\nFGDScore,many\n",
        "scorer,tie_rate\nFGDScore,nan\n",
        "scorer,tie_rate\nFGDScore,1.5\n",
        "scorer,tie_rate\nFGDScore,-0.1\n",
    ],
    ids=["no row", "no tie_rate column", "not a number", "not finite", "above 1", "below 0"],
)
def test_run_fails_without_writing_the_report_when_a_tie_rate_file_is_not_one_the_report_can_use(
    tmp_path: Path, content: str, capsys: pytest.CaptureFixture[str]
) -> None:
    report_text = _tie_break_report_text(tmp_path)
    tie_rates = tmp_path / "tie-rates"
    _write_tie_rates(tie_rates, "evaluator", "FGD", "0.5")
    bad = tie_rates / "evaluator" / "FGD.csv"
    bad.write_text(content, encoding="utf-8")
    writer = FakeReportWriter()

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--report-text", str(report_text), "--tie-rate-dir", str(tie_rates)],
        read_record_texts=lambda _: _environment_texts(("evaluator", "FGD", 2), ("evaluator", "FGDRandomTieBreak", 5)),
        writer_factory=lambda _: writer,
    )

    assert code == 1
    assert "report.md" not in writer.texts
    assert str(bad) in capsys.readouterr().err


def test_run_warns_when_the_report_text_has_a_tie_break_but_no_tie_rate_dir_is_given(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report_text = _tie_break_report_text(tmp_path)
    texts = _environment_texts(("evaluator", "FGD", 2), ("evaluator", "FGDRandomTieBreak", 5))

    report = _report_of(texts, "--report-text", str(report_text))

    assert "| FGD | 2.0000 | 5.0000 | 3.0000 |  |" in report
    assert "warning: --tie-rate-dir not given; the tie rates will be empty" in capsys.readouterr().err


def test_run_fails_without_writing_the_report_when_the_tie_rate_dir_does_not_exist(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    report_text = _tie_break_report_text(tmp_path)
    missing = tmp_path / "no-such-dir"
    writer = FakeReportWriter()

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--report-text", str(report_text), "--tie-rate-dir", str(missing)],
        read_record_texts=lambda _: _environment_texts(("evaluator", "FGD", 2), ("evaluator", "FGDRandomTieBreak", 5)),
        writer_factory=lambda _: writer,
    )

    assert code == 1
    assert "report.md" not in writer.texts
    assert str(missing) in capsys.readouterr().err


@pytest.mark.parametrize(("tie_rate", "shown"), [("0", "0.0000"), ("1", "1.0000")], ids=["zero", "one"])
def test_run_accepts_a_tie_rate_of_exactly_zero_or_one(tmp_path: Path, tie_rate: str, shown: str) -> None:
    report_text = _tie_break_report_text(tmp_path)
    tie_rates = tmp_path / "tie-rates"
    _write_tie_rates(tie_rates, "evaluator", "FGD", tie_rate)
    texts = _environment_texts(("evaluator", "FGD", 2), ("evaluator", "FGDRandomTieBreak", 5))

    report = _report_of(texts, "--report-text", str(report_text), "--tie-rate-dir", str(tie_rates))

    assert f"| FGD | 2.0000 | 5.0000 | 3.0000 | {shown} |" in report


# --- run: where each scheduler's choice stood in the name order of the nodes the Pod fitted on ---


def _write_ranks(directory: Path, environment: str, profile: str, placements: str, median: str, mean: str) -> None:
    (directory / environment).mkdir(parents=True, exist_ok=True)
    (directory / environment / f"{profile}.csv").write_text(
        f"placements,median_rank,mean_rank\n{placements},{median},{mean}\n", encoding="utf-8"
    )


def _rank_section_of(report: str) -> str:
    return report.split("## 名前の順の順位")[1].split("\n## ")[0]


def test_run_lists_the_name_order_rank_of_each_scheduler_that_has_a_rank_file_in_each_environment(tmp_path: Path) -> None:
    ranks = tmp_path / "ranks"
    _write_ranks(ranks, "evaluator", "FGD", "8334", "0.0164", "0.0475")
    _write_ranks(ranks, "evaluator", "BestFit", "8334", "0.1", "0.2")
    _write_ranks(ranks, "original-simulator", "FGD", "8334", "0.0164", "0.0475")
    texts = _environment_texts(
        ("evaluator", "FGD", 2),
        ("evaluator", "BestFit", 3),
        ("evaluator", "NameOrder", 4),
        ("original-simulator", "FGD", 1),
    )

    report = _report_of(texts, "--rank-dir", str(ranks))

    section = _rank_section_of(report)
    evaluator = section.split("### evaluator")[1].split("### original-simulator")[0]
    original = section.split("### original-simulator")[1]
    assert "| スケジューラ | 配置の数 | 順位の中央値 | 順位の平均 |" in evaluator
    assert "| FGD | 8334 | 0.0164 | 0.0475 |" in evaluator
    assert "| BestFit | 8334 | 0.1000 | 0.2000 |" in evaluator
    assert "NameOrder" not in evaluator
    assert "| FGD | 8334 | 0.0164 | 0.0475 |" in original


@pytest.mark.parametrize(
    "content",
    [
        "placements,median_rank,mean_rank\n",
        "placements,mean_rank\n10,0.5\n",
        "placements,median_rank,mean_rank\nmany,0.5,0.5\n",
        "placements,median_rank,mean_rank\n10,0.5,nan\n",
        "placements,median_rank,mean_rank\n10,0.5,1.5\n",
        "placements,median_rank,mean_rank\n10,-0.1,0.5\n",
        "placements,median_rank,mean_rank\n10,,\n",
    ],
    ids=["no row", "no median column", "placements not a number", "not finite", "above 1", "below 0", "no ranks though it placed"],
)
def test_run_fails_without_writing_the_report_when_a_rank_file_is_not_one_the_report_can_use(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], content: str
) -> None:
    ranks = tmp_path / "ranks"
    _write_ranks(ranks, "evaluator", "FGD", "10", "0.5", "0.5")
    bad = ranks / "evaluator" / "FGD.csv"
    bad.write_text(content, encoding="utf-8")
    writer = FakeReportWriter()

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--rank-dir", str(ranks)],
        read_record_texts=lambda _: _environment_texts(("evaluator", "FGD", 2)),
        writer_factory=lambda _: writer,
    )

    assert code == 1
    assert "report.md" not in writer.texts
    assert str(bad) in capsys.readouterr().err


def test_run_fails_without_writing_the_report_when_the_rank_dir_does_not_exist(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    missing = tmp_path / "no-such-dir"
    writer = FakeReportWriter()

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--rank-dir", str(missing)],
        read_record_texts=lambda _: _environment_texts(("evaluator", "FGD", 2)),
        writer_factory=lambda _: writer,
    )

    assert code == 1
    assert "report.md" not in writer.texts
    assert str(missing) in capsys.readouterr().err


def test_run_leaves_the_ranks_empty_for_a_scheduler_that_placed_nothing(tmp_path: Path) -> None:
    ranks = tmp_path / "ranks"
    _write_ranks(ranks, "evaluator", "FGD", "0", "", "")

    report = _report_of(_environment_texts(("evaluator", "FGD", 2)), "--rank-dir", str(ranks))

    assert "| FGD | 0 |  |  |" in _rank_section_of(report)


# --- run: whether the records of the two environments matched ---


def _write_record_match(path: Path, **schedulers: dict) -> Path:
    path.write_text(json.dumps(schedulers, ensure_ascii=False), encoding="utf-8")
    return path


def _record_match_section_of(report: str) -> str:
    return report.split("## 記録の一致")[1].split("\n## ")[0]


def test_run_lists_how_many_records_of_each_scheduler_were_compared_and_matched_and_the_first_mismatch(tmp_path: Path) -> None:
    record_match = _write_record_match(
        tmp_path / "match.json",
        FGD={"compared": 12079, "matched": 12079, "first_mismatch": ""},
        BestFit={"compared": 12079, "matched": 12000, "first_mismatch": "record 13: node n1 != n2"},
    )

    report = _report_of(_environment_texts(("evaluator", "FGD", 2)), "--record-match", str(record_match))

    section = _record_match_section_of(report)
    assert "| スケジューラ | 比べた記録の数 | 一致した記録の数 | 最初の食い違い |" in section
    assert "| BestFit | 12079 | 12000 | record 13: node n1 != n2 |" in section
    assert "| FGD | 12079 | 12079 | なし |" in section


@pytest.mark.parametrize(
    "content",
    [
        "not json",
        "[]",
        '{"FGD": {"compared": 10, "matched": 10}}',
        '{"FGD": {"compared": "many", "matched": 10, "first_mismatch": ""}}',
        '{"FGD": {"compared": 10, "matched": 11, "first_mismatch": ""}}',
        '{"FGD": {"compared": 10, "matched": 9, "first_mismatch": ""}}',
    ],
    ids=["not json", "not an object", "no first_mismatch", "compared not a number", "matched above compared", "mismatch without a place"],
)
def test_run_fails_without_writing_the_report_when_the_record_match_file_is_not_one_the_report_can_use(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], content: str
) -> None:
    bad = tmp_path / "match.json"
    bad.write_text(content, encoding="utf-8")
    writer = FakeReportWriter()

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--record-match", str(bad)],
        read_record_texts=lambda _: _environment_texts(("evaluator", "FGD", 2)),
        writer_factory=lambda _: writer,
    )

    assert code == 1
    assert "report.md" not in writer.texts
    assert str(bad) in capsys.readouterr().err


def test_run_fails_without_writing_the_report_when_the_record_match_file_does_not_exist(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = tmp_path / "no-such.json"
    writer = FakeReportWriter()

    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", "--record-match", str(missing)],
        read_record_texts=lambda _: _environment_texts(("evaluator", "FGD", 2)),
        writer_factory=lambda _: writer,
    )

    assert code == 1
    assert "report.md" not in writer.texts
    assert str(missing) in capsys.readouterr().err


# --- run: the result of one seed, in a form another aggregation can read ---


def _seed_result_of(texts: list[tuple[Path, str]], *extra_args: str) -> dict:
    writer = FakeReportWriter()
    code = aggregate.run(
        ["--records-dir", "unused", "--output-dir", "unused", *extra_args],
        read_record_texts=lambda _: texts,
        writer_factory=lambda _: writer,
    )
    assert code == 0
    return json.loads(writer.texts["seed-result.json"])


def test_run_writes_the_seed_of_the_records_and_the_metrics_of_each_scheduler_in_each_environment_as_json() -> None:
    texts = _environment_texts(("evaluator", "FGD", 2), ("evaluator", "BestFit", 3), ("original-simulator", "FGD", 1))

    result = _seed_result_of(texts)

    assert result["seed"] == "seed-1"
    assert result["environments"]["evaluator"]["FGD"]["metrics"]["wait_time_mean"] == 2.0
    assert result["environments"]["evaluator"]["BestFit"]["metrics"]["wait_time_mean"] == 3.0
    assert result["environments"]["original-simulator"]["FGD"]["metrics"]["wait_time_mean"] == 1.0


def test_run_writes_a_null_seed_when_the_records_were_made_with_different_seeds() -> None:
    texts = _environment_texts(("evaluator", "FGD", 2), ("evaluator", "BestFit", 3))
    other = texts[1][1].replace('"seed":"seed-1"', '"seed":"seed-2"').replace('"seed": "seed-1"', '"seed": "seed-2"')
    assert other != texts[1][1]

    result = _seed_result_of([texts[0], (texts[1][0], other)])

    assert result["seed"] is None


def test_run_writes_the_tie_rate_and_the_rank_of_each_scheduler_that_has_them_and_null_for_the_others(tmp_path: Path) -> None:
    report_text = _tie_break_report_text(tmp_path)
    tie_rates = tmp_path / "tie-rates"
    _write_tie_rates(tie_rates, "evaluator", "FGD", "0.8906")
    ranks = tmp_path / "ranks"
    _write_ranks(ranks, "evaluator", "FGD", "8334", "0.0164", "0.0475")
    _write_ranks(ranks, "evaluator", "FGDRandomTieBreak", "0", "", "")
    texts = _environment_texts(("evaluator", "FGD", 2), ("evaluator", "FGDRandomTieBreak", 5), ("original-simulator", "FGD", 1))

    result = _seed_result_of(texts, "--report-text", str(report_text), "--tie-rate-dir", str(tie_rates), "--rank-dir", str(ranks))

    fgd = result["environments"]["evaluator"]["FGD"]
    assert fgd["tie_rate"] == 0.8906
    assert fgd["rank"] == {"placements": 8334, "median": 0.0164, "mean": 0.0475}
    assert result["environments"]["evaluator"]["FGDRandomTieBreak"]["tie_rate"] is None
    assert result["environments"]["evaluator"]["FGDRandomTieBreak"]["rank"] == {"placements": 0, "median": None, "mean": None}
    assert result["environments"]["original-simulator"]["FGD"]["tie_rate"] is None
    assert result["environments"]["original-simulator"]["FGD"]["rank"] is None


def test_run_writes_how_much_worse_each_pair_gets_in_each_environment_and_the_record_match(tmp_path: Path) -> None:
    report_text = _tie_break_report_text(tmp_path)
    record_match = _write_record_match(tmp_path / "match.json", FGD={"compared": 12079, "matched": 12079, "first_mismatch": ""})
    texts = _environment_texts(
        ("evaluator", "FGD", 2),
        ("evaluator", "FGDRandomTieBreak", 5),
        ("evaluator", "BestFit", 3),
        ("evaluator", "BestFitRandomTieBreak", 4),
        ("original-simulator", "FGD", 1),
        ("original-simulator", "FGDRandomTieBreak", 6),
    )

    result = _seed_result_of(texts, "--report-text", str(report_text), "--record-match", str(record_match))

    assert result["tie_break"]["metric"] == "wait_time_mean"
    pairs = {pair["name_order"]: pair for pair in result["tie_break"]["pairs"]}
    assert pairs["FGD"]["random"] == "FGDRandomTieBreak"
    assert pairs["FGD"]["environments"] == {
        "evaluator": {"name_order": 2.0, "random": 5.0, "harm": 3.0},
        "original-simulator": {"name_order": 1.0, "random": 6.0, "harm": 5.0},
    }
    assert pairs["BestFit"]["environments"]["evaluator"] == {"name_order": 3.0, "random": 4.0, "harm": 1.0}
    assert pairs["BestFit"]["environments"]["original-simulator"] == {"name_order": None, "random": None, "harm": None}
    assert result["record_match"] == {"FGD": {"compared": 12079, "matched": 12079, "first_mismatch": ""}}


# --- run with seed-summary: the results of several seeds side by side ---


# --- run with seed-summary: the results of several seeds side by side ---


def _env_result(**schedulers: dict) -> dict:
    return {name: {"metrics": {"m": value}, "tie_rate": None, "rank": None} for name, value in schedulers.items()}


def _seed_result_doc(seed: str | None, environments: dict, **extra) -> dict:
    return {"format": "seed-result/1", "seed": seed, "environments": environments, "record_match": {}, **extra}


def _write_seed_result(directory: Path, doc: dict) -> str:
    path = directory / f"result-{doc['seed']}-{len(list(directory.iterdir()))}.json"
    path.write_text(json.dumps(doc), encoding="utf-8")
    return str(path)


def _summary_of(tmp_path: Path, docs: list[dict], *extra_args: str) -> str:
    args = ["--output-dir", "unused", *extra_args]
    for doc in docs:
        args += ["--seed-result", _write_seed_result(tmp_path, doc)]
    writer = FakeReportWriter()
    code = aggregate.run(["seed-summary", *args], writer_factory=lambda _: writer)
    assert code == 0
    return writer.texts["seed-summary.md"]


def test_run_seed_summary_lists_each_schedulers_value_in_each_seed_with_the_mean_the_minimum_and_the_maximum(tmp_path: Path) -> None:
    docs = [
        _seed_result_doc("43", {"evaluator": _env_result(FGD=0.07)}),
        _seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)}),
    ]

    summary = _summary_of(tmp_path, docs)

    assert "| スケジューラ | 42 | 43 | 平均 | 最小 | 最大 |" in summary
    assert "| FGD | 0.0500 | 0.0700 | 0.0600 | 0.0500 | 0.0700 |" in summary


def _tie_break_of(metric: str, *pairs: tuple[str, str, dict[str, float]]) -> dict:
    return {
        "metric": metric,
        "pairs": [
            {"name_order": name_order, "random": random, "environments": {env: {"harm": harm} for env, harm in harms.items()}}
            for name_order, random, harms in pairs
        ],
    }


def test_run_seed_summary_lists_only_the_metric_the_tie_break_is_measured_in_and_how_much_worse_each_pair_gets_in_each_seed(
    tmp_path: Path,
) -> None:
    def doc(seed: str, harm: float) -> dict:
        environments = {"evaluator": {"FGD": {"metrics": {"m": 0.05, "other": 7.0}, "tie_rate": None, "rank": None}}}
        return _seed_result_doc(seed, environments, tie_break=_tie_break_of("m", ("FGD", "FGDRandomTieBreak", {"evaluator": harm})))

    summary = _summary_of(tmp_path, [doc("42", 0.05), doc("43", 0.03)])

    assert "## other" not in summary
    harm = summary.split("## 同点を乱数で割ったときの悪化の幅")[1]
    assert "| スケジューラ | 42 | 43 | 平均 | 最小 | 最大 |" in harm
    assert "| FGD | 0.0500 | 0.0300 | 0.0400 | 0.0300 | 0.0500 |" in harm


def test_run_seed_summary_lists_the_mean_name_rank_and_the_tie_rate_of_each_scheduler_in_each_seed(tmp_path: Path) -> None:
    def doc(seed: str, rank_mean: float | None, tie_rate: float | None) -> dict:
        rank = None if rank_mean is None else {"placements": 10, "median": 0.0, "mean": rank_mean}
        environments = {
            "evaluator": {"FGD": {"metrics": {"m": 0.05}, "tie_rate": tie_rate, "rank": rank}, **_env_result(FGDRandomTieBreak=0.1)}
        }
        return _seed_result_doc(seed, environments)

    summary = _summary_of(tmp_path, [doc("42", 0.04, 0.8), doc("43", 0.06, 0.9), doc("44", None, None)])

    ranks = summary.split("## 名前の順位の平均")[1].split("\n## ")[0]
    assert "| FGD | 0.0400 | 0.0600 | n/a | 0.0500 | 0.0400 | 0.0600 |" in ranks
    ties = summary.split("## 同点の割合")[1].split("\n## ")[0]
    assert "| FGD | 0.8000 | 0.9000 | n/a | 0.8500 | 0.8000 | 0.9000 |" in ties
    assert "FGDRandomTieBreak" not in ranks
    assert "FGDRandomTieBreak" not in ties


def _matches(**schedulers: tuple[int, int]) -> dict:
    return {
        name: {"compared": c, "matched": k, "first_mismatch": "" if c == k else "record 13: node n1 != n2"}
        for name, (c, k) in schedulers.items()
    }


def test_run_seed_summary_lists_the_record_match_of_each_seed_and_leaves_a_mismatched_seed_out_of_the_mean_the_minimum_and_the_maximum(
    tmp_path: Path,
) -> None:
    docs = [
        _seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)}, record_match=_matches(FGD=(100, 100))),
        _seed_result_doc("43", {"evaluator": _env_result(FGD=0.90)}, record_match=_matches(FGD=(100, 99))),
        _seed_result_doc("44", {"evaluator": _env_result(FGD=0.07)}, record_match=_matches(FGD=(100, 100))),
    ]

    summary = _summary_of(tmp_path, docs)

    match = summary.split("## 記録の一致")[1].split("\n## ")[0]
    assert "| シード | FGD |" in match
    assert "| 42 | 100/100 |" in match
    assert "| 43 | 食い違い 99/100: record 13: node n1 != n2 |" in match
    assert "| FGD | 0.0500 | 0.9000 | 0.0700 | 0.0600 | 0.0500 | 0.0700 |" in summary
    assert "平均・最小・最大に入れなかったシード: 43" in summary


def test_run_seed_summary_leaves_the_mean_the_minimum_and_the_maximum_empty_when_every_seed_of_a_row_is_left_out(tmp_path: Path) -> None:
    docs = [_seed_result_doc("42", {"evaluator": _env_result(FGD=0.9)}, record_match=_matches(FGD=(100, 99)))]

    summary = _summary_of(tmp_path, docs)

    assert "| FGD | 0.9000 | n/a | n/a | n/a |" in summary


def test_run_seed_summary_orders_the_seeds_by_number_not_by_text(tmp_path: Path) -> None:
    docs = [_seed_result_doc(seed, {"evaluator": _env_result(FGD=0.05)}) for seed in ("10", "9")]

    summary = _summary_of(tmp_path, docs)

    assert "| スケジューラ | 9 | 10 | 平均 | 最小 | 最大 |" in summary


_GOOD_SEED_RESULT = _seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)})


@pytest.mark.parametrize(
    "content",
    ["not json", json.dumps({**_GOOD_SEED_RESULT, "format": "seed-result/2"}), json.dumps({**_GOOD_SEED_RESULT, "seed": None}), None],
    ids=["not json", "other format", "no single seed", "no such file"],
)
def test_run_seed_summary_fails_without_writing_the_summary_when_a_result_is_not_one_the_summary_can_use(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], content: str | None
) -> None:
    bad = tmp_path / "bad.json"
    if content is not None:
        bad.write_text(content, encoding="utf-8")
    good = _write_seed_result(tmp_path, _seed_result_doc("43", {"evaluator": _env_result(FGD=0.05)}))
    writer = FakeReportWriter()

    code = aggregate.run(
        ["seed-summary", "--output-dir", "unused", "--seed-result", good, "--seed-result", str(bad)], writer_factory=lambda _: writer
    )

    assert code == 1
    assert "seed-summary.md" not in writer.texts
    assert str(bad) in capsys.readouterr().err


def test_run_seed_summary_fails_without_writing_the_summary_when_two_results_are_of_the_same_seed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    doc = _seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)})
    writer = FakeReportWriter()

    code = aggregate.run(
        [
            "seed-summary",
            "--output-dir",
            "unused",
            "--seed-result",
            _write_seed_result(tmp_path, doc),
            "--seed-result",
            _write_seed_result(tmp_path, doc),
        ],
        writer_factory=lambda _: writer,
    )

    assert code == 1
    assert "seed-summary.md" not in writer.texts
    assert "42" in capsys.readouterr().err


def _fails_naming(tmp_path: Path, capsys: pytest.CaptureFixture[str], docs: list[dict]) -> None:
    paths = [_write_seed_result(tmp_path, doc) for doc in docs]
    writer = FakeReportWriter()

    code = aggregate.run(
        ["seed-summary", "--output-dir", "unused", *(arg for path in paths for arg in ("--seed-result", path))],
        writer_factory=lambda _: writer,
    )

    assert code == 1
    assert "seed-summary.md" not in writer.texts
    assert paths[-1] in capsys.readouterr().err


@pytest.mark.parametrize(
    "remove",
    ["environments", "record_match"],
    ids=["no environments", "no record_match"],
)
def test_run_seed_summary_fails_naming_the_file_when_a_result_lacks_a_part_the_summary_reads(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], remove: str
) -> None:
    bad = _seed_result_doc("43", {"evaluator": _env_result(FGD=0.05)})
    del bad[remove]

    _fails_naming(tmp_path, capsys, [_seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)}), bad])


def test_run_seed_summary_fails_naming_the_file_when_the_tie_break_of_a_result_has_no_pairs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bad = _seed_result_doc("43", {"evaluator": _env_result(FGD=0.05)}, tie_break={"metric": "m"})

    _fails_naming(tmp_path, capsys, [_seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)}), bad])


def _with_tie_break(seed: str, metric: str | None) -> dict:
    extra = {} if metric is None else {"tie_break": _tie_break_of(metric, ("FGD", "FGDRandomTieBreak", {"evaluator": 0.05}))}
    return _seed_result_doc(seed, {"evaluator": _env_result(FGD=0.05)}, **extra)


@pytest.mark.parametrize(
    ("lower", "higher"),
    [("m", None), (None, "m"), ("m", "other")],
    ids=["the later seed has none", "the earlier seed has none", "different metrics"],
)
def test_run_seed_summary_fails_naming_the_file_when_the_seeds_disagree_on_how_the_tie_break_was_measured(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], lower: str | None, higher: str | None
) -> None:
    _fails_naming(tmp_path, capsys, [_with_tie_break("42", lower), _with_tie_break("43", higher)])


def test_run_seed_summary_names_the_expected_seeds_that_have_no_result_and_takes_the_mean_of_the_rest(tmp_path: Path) -> None:
    docs = [_seed_result_doc(seed, {"evaluator": _env_result(FGD=value)}) for seed, value in (("42", 0.05), ("44", 0.07))]

    summary = _summary_of(tmp_path, docs, "--expected-seeds", "42,43,44")

    assert "欠けたシード: 43" in summary
    assert "| FGD | 0.0500 | 0.0700 | 0.0600 | 0.0500 | 0.0700 |" in summary


def test_run_seed_summary_does_not_mention_missing_seeds_when_every_expected_seed_has_a_result(tmp_path: Path) -> None:
    docs = [_seed_result_doc(seed, {"evaluator": _env_result(FGD=0.05)}) for seed in ("42", "43")]

    summary = _summary_of(tmp_path, docs, "--expected-seeds", "42,43")

    assert "欠けた" not in summary


def test_run_seed_summary_takes_the_title_and_the_limitations_from_the_report_text(tmp_path: Path) -> None:
    report_text = tmp_path / "report.json"
    report_text.write_text(json.dumps({"title": "10 本のシードの結果", "limitations": ["入力は 1 つの変換でできた。"]}), encoding="utf-8")

    summary = _summary_of(tmp_path, [_seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)})], "--report-text", str(report_text))

    assert summary.startswith("# 10 本のシードの結果\n")
    assert "## 結果の限界\n\n- 入力は 1 つの変換でできた。" in summary


class _FailingWriter:
    def write_text(self, relpath: str, content: str) -> None:
        raise OSError("disk full")


def test_run_seed_summary_fails_saying_where_it_could_not_write_when_the_summary_cannot_be_written(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    result = _write_seed_result(tmp_path, _seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)}))

    code = aggregate.run(["seed-summary", "--output-dir", "out-dir", "--seed-result", result], writer_factory=lambda _: _FailingWriter())

    assert code == 1
    assert "out-dir" in capsys.readouterr().err


def test_run_seed_summary_leaves_the_record_match_cell_empty_for_a_seed_without_that_scheduler(tmp_path: Path) -> None:
    docs = [
        _seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)}, record_match=_matches(FGD=(10, 10), BestFit=(10, 10))),
        _seed_result_doc("43", {"evaluator": _env_result(FGD=0.05)}, record_match=_matches(FGD=(10, 10))),
    ]

    summary = _summary_of(tmp_path, docs)

    assert "| 43 |  | 10/10 |" in summary


def test_run_seed_summary_reads_the_result_run_writes_for_a_seed_with_a_tie_break(tmp_path: Path) -> None:
    report_text = _tie_break_report_text(tmp_path)
    texts = _environment_texts(
        ("evaluator", "FGD", 2),
        ("evaluator", "FGDRandomTieBreak", 5),
        ("original-simulator", "FGD", 1),
        ("original-simulator", "FGDRandomTieBreak", 6),
    )

    summary = _summary_of(tmp_path, [_seed_result_of(texts, "--report-text", str(report_text))])

    harm = summary.split("## 同点を乱数で割ったときの悪化の幅")[1]
    assert "| FGD | 3.0000 | 3.0000 | 3.0000 | 3.0000 |" in harm
    assert "| FGD | 5.0000 | 5.0000 | 5.0000 | 5.0000 |" in harm


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__]))


@pytest.mark.parametrize("content", ["not json", '{"title": 3}', None], ids=["not json", "no title text", "no such file"])
def test_run_seed_summary_fails_without_writing_the_summary_when_the_report_text_is_not_one_the_summary_can_use(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], content: str | None
) -> None:
    bad = tmp_path / "report.json"
    if content is not None:
        bad.write_text(content, encoding="utf-8")
    good = _write_seed_result(tmp_path, _seed_result_doc("42", {"evaluator": _env_result(FGD=0.05)}))
    writer = FakeReportWriter()

    code = aggregate.run(
        ["seed-summary", "--output-dir", "unused", "--seed-result", good, "--report-text", str(bad)], writer_factory=lambda _: writer
    )

    assert code == 1
    assert "seed-summary.md" not in writer.texts
    assert str(bad) in capsys.readouterr().err


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__]))
