"""CLI entry for continuous paper. The live feed is replaced; nothing is dialed."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from pumpgrok.cli import verbs_state
from pumpgrok.cli.codes import EXIT_LIVE, EXIT_OK
from pumpgrok.cli.dispatch import main
from pumpgrok.core.manifests import EXPECTED_SEAT_IDS, roster_tool_names
from pumpgrok.datafeed import transport as datafeed_transport
from pumpgrok.ledger import operator_choices as oc

_KEY = "paid-rpc-key-sentinel"


@pytest.fixture(autouse=True)
def clean_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.chdir(tmp_path)
    for name in list(os.environ):
        if name.startswith("PUMPGROK_"):
            monkeypatch.delenv(name)
    yield


@pytest.fixture
def complete_authority(monkeypatch: pytest.MonkeyPatch) -> None:
    decisions: dict[str, oc.Decision] = {}
    for seat in EXPECTED_SEAT_IDS:
        for tool in roster_tool_names(oc.DEFAULT_CONTRACTS_DIR, seat):
            scope = oc.tool_scope(seat, tool)
            decisions[scope] = oc.Decision(
                scope=scope,
                decision="allow",
                by="human:operator",
                digest="digest",
                idempotency_key="key",
                payload={},
                bound=True,
            )
    monkeypatch.setattr(oc, "read_authority", lambda *_a, **_k: decisions)


def test_run_paper_without_replay_starts_the_live_desk(
    complete_authority: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seen: dict[str, Any] = {}

    def fake_transport(endpoint: str, *, api_key: str = "") -> object:
        seen["endpoint"] = endpoint
        seen["api_key"] = api_key
        return object()

    def fake_serve(**kwargs: Any) -> int:
        seen["serve"] = kwargs
        return EXIT_OK

    monkeypatch.setenv("PUMPGROK_RPC__ENDPOINTS", '["https://rpc.example.invalid"]')
    monkeypatch.setenv("PUMPGROK_RPC__API_KEY", _KEY)
    monkeypatch.setattr(datafeed_transport, "make_read_transport", fake_transport)
    monkeypatch.setattr(verbs_state.datafeed_transport, "make_read_transport", fake_transport)
    monkeypatch.setattr("pumpgrok.datafeed.feed_loop.serve_once", fake_serve)

    code = main(["run", "--mode", "paper"])
    captured = capsys.readouterr()
    assert code == EXIT_OK, captured.err
    assert seen["endpoint"] == "https://rpc.example.invalid"
    assert seen["api_key"] == _KEY
    assert seen["serve"]["once"] is False
    assert seen["serve"]["api_key"] == _KEY
    assert seen["serve"]["endpoint"] == "https://rpc.example.invalid"
    assert _KEY not in captured.out
    assert _KEY not in captured.err
    assert "var/live-serve/ledger.sqlite" in captured.out


def test_run_paper_once_without_replay_is_bounded(
    complete_authority: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, Any] = {}

    monkeypatch.setattr(
        verbs_state.datafeed_transport,
        "make_read_transport",
        lambda endpoint, *, api_key="": object(),
    )
    monkeypatch.setattr(
        "pumpgrok.datafeed.feed_loop.serve_once",
        lambda **kwargs: seen.update(kwargs) or EXIT_OK,
    )
    assert main(["run", "--mode", "paper", "--once"]) == EXIT_OK
    assert seen["once"] is True


def test_run_paper_without_an_endpoint_is_a_usage_error(
    complete_authority: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("PUMPGROK_RPC__ENDPOINTS", "[]")
    code = main(["run", "--mode", "paper"])
    assert code == 1
    assert "RPC endpoint" in capsys.readouterr().err


def test_run_live_stays_refused(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    called: list[str] = []
    monkeypatch.setattr(
        "pumpgrok.datafeed.feed_loop.serve_once",
        lambda **_kwargs: called.append("serve") or EXIT_OK,
    )
    code = main(["run", "--mode", "live"])
    assert code == EXIT_LIVE
    assert called == []
    assert capsys.readouterr().err.strip() != ""
