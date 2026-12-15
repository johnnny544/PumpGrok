"""feed.jsonl stays under a caller-set byte cap by dropping the oldest lines."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from pumpgrok.replay.clock import FixtureClock
from pumpgrok.replay.live_recorder import FEED_NAME, LiveRecorder


def _recorder(tmp_path: Path, cap: int | None = None) -> LiveRecorder:
    recorder = LiveRecorder(tmp_path, clock=FixtureClock(1_767_225_600.0))
    if cap is not None:
        recorder.cap_feed_bytes(cap)
    return recorder


def _frame(index: int) -> dict[str, object]:
    return {"stream": "logs", "payload": {"index": index, "pad": "x" * 30}}


def test_an_uncapped_feed_is_not_trimmed(tmp_path: Path) -> None:
    recorder = _recorder(tmp_path)
    recorder.record_frame(_frame(0))
    recorder.record_frame(_frame(1))
    text = (tmp_path / FEED_NAME).read_text(encoding="utf-8")
    assert text.count("\n") == 2
    assert not (tmp_path / f"{FEED_NAME}.trim").exists()


def test_cap_refuses_a_non_positive_integer(tmp_path: Path) -> None:
    recorder = LiveRecorder(tmp_path, clock=FixtureClock(0.0))
    with pytest.raises(ValueError):
        recorder.cap_feed_bytes(0)
    with pytest.raises(ValueError):
        recorder.cap_feed_bytes(True)  # type: ignore[arg-type]


def test_feed_over_the_cap_keeps_the_newest_complete_lines(tmp_path: Path) -> None:
    recorder = _recorder(tmp_path, cap=10_000_000)
    recorder.record_frame(_frame(0))
    recorder.record_frame(_frame(1))
    raw_both = (tmp_path / FEED_NAME).read_bytes()
    first, second = raw_both.splitlines(keepends=True)
    # Fits the newest line and not the pair. The cut lands inside the older line.
    recorder.cap_feed_bytes(len(second) + 5)
    recorder._trim_feed()
    raw = (tmp_path / FEED_NAME).read_bytes()
    assert raw == second
    assert len(raw) < len(first) + len(second)
    lines = [json.loads(line) for line in raw.decode("utf-8").splitlines() if line]
    assert [line["payload"]["index"] for line in lines] == [1]
    assert not (tmp_path / f"{FEED_NAME}.trim").exists()


def test_a_feed_without_a_newline_over_the_cap_is_cleared(tmp_path: Path) -> None:
    recorder = _recorder(tmp_path, cap=4)
    path = tmp_path / FEED_NAME
    path.write_bytes(b"abcdef")
    recorder._trim_feed()
    assert path.read_bytes() == b""


def test_a_line_longer_than_the_cap_is_dropped_whole(tmp_path: Path) -> None:
    recorder = _recorder(tmp_path, cap=8)
    recorder.record_frame(_frame(0))
    assert (tmp_path / FEED_NAME).read_bytes() == b""


def test_trim_before_any_frame_is_a_no_op(tmp_path: Path) -> None:
    recorder = _recorder(tmp_path, cap=32)
    recorder._trim_feed()
    assert not (tmp_path / FEED_NAME).exists()


def test_a_leftover_trim_file_is_removed_on_open(tmp_path: Path) -> None:
    leftover = tmp_path / f"{FEED_NAME}.trim"
    leftover.write_bytes(b"partial")
    _recorder(tmp_path)
    assert not leftover.exists()


def test_restart_after_a_trim_still_appends(tmp_path: Path) -> None:
    first = _recorder(tmp_path, cap=10_000_000)
    first.record_frame(_frame(0))
    first.record_frame(_frame(1))
    second_line = (tmp_path / FEED_NAME).read_bytes().splitlines(keepends=True)[1]
    first.cap_feed_bytes(len(second_line))
    first._trim_feed()
    cap = len(second_line)
    restarted = _recorder(tmp_path, cap=cap)
    restarted.record_frame(_frame(2))
    raw = (tmp_path / FEED_NAME).read_bytes()
    assert len(raw) <= cap
    lines = [json.loads(line) for line in raw.decode("utf-8").splitlines() if line]
    assert [line["payload"]["index"] for line in lines] == [2]
