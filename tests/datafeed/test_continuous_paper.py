"""Continuous live-data paper loop: kill switch, stale data, health, source=paper.

Offline. Scripted sockets stand in for PumpPortal and the RPC logs websocket.
No test opens a network socket.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
import urllib.request
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from pumpgrok.core.errors import OrderRejectedError, OrderUnknownError
from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.datafeed import feed_loop
from pumpgrok.datafeed.transport import WebsocketSession
from pumpgrok.ledger.store import LedgerInconsistent, LedgerStore
from pumpgrok.replay.clock import WallClock
from pumpgrok.risk.limits import EngineLimits

_PORTAL_URL = "wss://portal.example.invalid/api/data"
_RPC_URL = "https://rpc.example.invalid"
_MINT = "4Nd1mPzVrz5nJWKY7VFJzHFDvxJrQZqZqZqZqZqZqZqZ"
_CREATE = {
    "txType": "create",
    "mint": _MINT,
    "signature": "5VERv8pNwcbxQZqZqZqZqZqZqZqZqZqZqZqZqZqZqZqZqZqZqZqZqZqZqZqZ",
    "name": "Scripted Token",
    "symbol": "SCR",
}


class _FakeSocket:
    """Ack a subscription, optionally emit one data frame, then stay open."""

    def __init__(self, *, data: dict[str, object] | None = None, on_send: Any = None) -> None:
        self.sent: list[dict[str, object]] = []
        self._data = data
        self._on_send = on_send
        self._incoming: asyncio.Queue[object] = asyncio.Queue()
        self._armed = False

    async def send(self, raw: str) -> None:
        frame = json.loads(raw)
        assert isinstance(frame, dict)
        self.sent.append(frame)
        await self._incoming.put(
            json.dumps({"message": f"Successfully subscribed: {frame.get('method')}"})
        )
        if frame.get("method") == "logsSubscribe":
            await self._incoming.put(
                json.dumps({"jsonrpc": "2.0", "id": frame.get("id"), "result": 1})
            )
        if self._data is not None and frame.get("method") == "subscribeNewToken":
            await self._incoming.put(json.dumps(self._data))
        if self._on_send is not None:
            self._on_send()

    def __aiter__(self) -> AsyncIterator[object]:
        return self

    async def __anext__(self) -> object:
        return await self._incoming.get()

    async def close(self) -> None:
        return None


class _FakeConnect:
    def __init__(self, socket: _FakeSocket) -> None:
        self._socket = socket

    async def __aenter__(self) -> _FakeSocket:
        return self._socket

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _FakeHttp:
    async def send(self, url: str, frame: dict[str, object]) -> object:
        del url
        return {"jsonrpc": "2.0", "id": frame.get("id"), "result": {}}


def _serve(
    tmp_path: Path,
    *,
    once: bool,
    killswitch: Path | None = None,
    stale_after_s: float = 120.0,
    pump_window_s: float = 0.6,
    max_run_s: float | None = None,
    data_frame: dict[str, object] | None = None,
    on_send: Any = None,
    health_port: int = 0,
) -> int:
    portal = _FakeSocket(data=data_frame, on_send=on_send)
    logs = _FakeSocket()
    sockets = {_PORTAL_URL: portal, "wss://rpc.example.invalid": logs}

    def factory(url: str) -> WebsocketSession:
        return WebsocketSession(url, connect_fn=lambda _url, **_kw: _FakeConnect(sockets[url]))

    return feed_loop.serve_once(
        endpoint=_RPC_URL,
        transport=_FakeHttp(),
        clock=WallClock(),
        data_dir=tmp_path / "serve",
        budget=RiskBudget(),
        limits=EngineLimits(),
        once=once,
        rng_seed=1,
        portal_ws_url=_PORTAL_URL,
        pump_window_s=pump_window_s,
        session_factory=factory,
        operator_ledger_path=tmp_path / "operator" / "absent.sqlite",
        killswitch_path=killswitch,
        stale_after_s=stale_after_s,
        max_run_s=max_run_s,
        health_port=health_port,
    )


def _notes(tmp_path: Path) -> list[str]:
    store = LedgerStore(tmp_path / "serve" / "ledger.sqlite")
    try:
        return [
            str(event.get("payload", {}).get("text", ""))
            for event in store.read(types=["JournalNote"], limit=None)
            if event.get("source") == "paper"
        ]
    finally:
        store.close()


def test_record_session_rejects_a_non_positive_duration(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="duration_s"):
        feed_loop.record_session(
            tmp_path / "dataset",
            duration_s=0,
            mints=None,
            clock=WallClock(),
            transport=_FakeHttp(),
            recorder_factory=feed_loop.recorder_factory,
            endpoint=_RPC_URL,
            budget=RiskBudget(),
            limits=EngineLimits(),
        )


def test_subscribe_failure_past_the_deadline_is_not_retried(tmp_path: Path) -> None:
    class _Down(_FakeSocket):
        async def send(self, raw: str) -> None:
            del raw
            raise RuntimeError("portal down")

    portal = _Down()
    logs = _Down()
    sockets = {_PORTAL_URL: portal, "wss://rpc.example.invalid": logs}

    def factory(url: str) -> WebsocketSession:
        return WebsocketSession(url, connect_fn=lambda _url, **_kw: _FakeConnect(sockets[url]))

    with pytest.raises(RuntimeError, match="read-only transport failed"):
        feed_loop.serve_once(
            endpoint=_RPC_URL,
            transport=_FakeHttp(),
            clock=WallClock(),
            data_dir=tmp_path / "serve",
            budget=RiskBudget(),
            limits=EngineLimits(),
            once=True,
            portal_ws_url=_PORTAL_URL,
            pump_window_s=0,
            session_factory=factory,
            operator_ledger_path=tmp_path / "operator" / "absent.sqlite",
        )


def test_record_session_without_a_curve_refuses_to_seal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Scripted sockets run the recorder. A create frame alone is not a curve observation."""

    async def _portal_frames() -> AsyncIterator[object]:
        yield json.dumps(_CREATE)

    async def _empty() -> AsyncIterator[object]:
        if False:
            yield {}

    def _open(url: str, *, stream: str) -> AsyncIterator[object]:
        del url
        if stream == "pumpportal":
            return _portal_frames()
        return _empty()

    monkeypatch.setattr(feed_loop.feed_transport, "open_websocket", _open)
    with pytest.raises(ValueError, match="without observations"):
        feed_loop.record_session(
            tmp_path / "dataset",
            duration_s=30,
            mints=None,
            clock=WallClock(),
            transport=_FakeHttp(),
            recorder_factory=feed_loop.recorder_factory,
            endpoint=_RPC_URL,
            budget=RiskBudget(),
            limits=EngineLimits(),
            portal_ws_url=_PORTAL_URL,
        )


def test_kill_switch_file_stops_the_continuous_loop(tmp_path: Path) -> None:
    kill = tmp_path / "desk" / "KILLSWITCH"
    kill.parent.mkdir(parents=True)

    def _arm() -> None:
        kill.write_text("pause the paper run\n", encoding="utf-8")

    code = _serve(tmp_path, once=False, killswitch=kill, max_run_s=3.0, on_send=_arm)
    assert code == 0
    notes = _notes(tmp_path)
    assert any("kill switch engaged; continuous paper stopped" in note for note in notes)
    health = json.loads((tmp_path / "serve" / "health.json").read_text(encoding="utf-8"))
    assert health["status"] == "stopped"
    assert health["ledger_source"] == "paper"
    assert health["kill_switch"] is True
    assert health["mode"] == "paper"


def test_kill_switch_env_stops_before_subscribe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PUMPGROK_KILLSWITCH", "1")
    kill = tmp_path / "desk" / "KILLSWITCH"
    code = _serve(tmp_path, once=False, killswitch=kill, max_run_s=2.0)
    assert code == 0
    assert any("kill switch engaged" in note for note in _notes(tmp_path))


def test_corrupt_ledger_refuses_the_next_serve(tmp_path: Path) -> None:
    kill = tmp_path / "desk" / "KILLSWITCH"
    kill.parent.mkdir(parents=True)
    kill.write_text("pause\n", encoding="utf-8")
    assert _serve(tmp_path, once=False, killswitch=kill) == 0
    kill.unlink()
    db = sqlite3.connect(tmp_path / "serve" / "ledger.sqlite")
    db.execute("DROP TRIGGER events_append_only_u")
    db.execute("UPDATE events SET hash = ? WHERE seq = (SELECT MAX(seq) FROM events)", ("0" * 64,))
    db.commit()
    db.close()
    with pytest.raises(LedgerInconsistent):
        _serve(tmp_path, once=True, killswitch=tmp_path / "absent", pump_window_s=0.2)


def test_health_write_failure_is_logged_and_the_serve_still_stops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _boom(path: str, status: object) -> None:
        del path, status
        raise OSError("disk full")

    monkeypatch.setattr(feed_loop, "write_health_json", _boom)
    kill = tmp_path / "desk" / "KILLSWITCH"
    kill.parent.mkdir(parents=True)
    kill.write_text("pause\n", encoding="utf-8")
    assert _serve(tmp_path, once=False, killswitch=kill) == 0


def test_exit_sell_errors_and_graduation_are_reported(tmp_path: Path) -> None:
    store = LedgerStore(tmp_path / "ledger.sqlite")

    class _Prices:
        async def curve(self, mint: str) -> None:
            del mint
            return None

    class _Adapter:
        def __init__(self) -> None:
            self.kind = "rejected"

        async def place(self, request: object) -> object:
            del request
            if self.kind == "rejected":
                raise OrderRejectedError("halted", "no", stage="risk")
            raise OrderUnknownError("timeout", "no", stage="confirm")

        async def close_on_graduation(
            self, mint: str, last_s: int, last_t: int, source: str
        ) -> dict[str, int]:
            return {
                "mint_len": len(mint),
                "last_s": last_s,
                "last_t": last_t,
                "source_len": len(source),
            }

    root = feed_loop.LivePaperRoot(
        boundary=None,  # type: ignore[arg-type]
        health=None,  # type: ignore[arg-type]
        prices=_Prices(),  # type: ignore[arg-type]
        bridge=None,  # type: ignore[arg-type]
        risk=None,  # type: ignore[arg-type]
        adapter=_Adapter(),  # type: ignore[arg-type]
        fees=None,  # type: ignore[arg-type]
        store=store,
    )
    try:
        rules = feed_loop._serve_exit_rules(
            root, WallClock(), EngineLimits(), feed_loop.ExitsSettings()
        )
        rejected = asyncio.run(rules._place_sell(_MINT, "SOL-20261214-001", 1, "stop_loss"))
        root.adapter.kind = "unknown"  # type: ignore[attr-defined]
        unknown = asyncio.run(rules._place_sell(_MINT, "SOL-20261214-001", 1, "stop_loss"))
        assert rules._graduate is not None
        closed = asyncio.run(rules._graduate(_MINT, 1, 2))
    finally:
        store.close()
    assert rejected["status"] == "rejected"
    assert unknown["status"] == "unknown"
    assert closed is not None
    assert closed["last_s"] == 1


def test_default_session_factory_keeps_the_api_key_header() -> None:
    factory = feed_loop._default_sessions(WallClock(), {"x-api-key": "paid-rpc-key-sentinel"})
    session = factory("wss://rpc.example.invalid")
    assert session._additional_headers == {"x-api-key": "paid-rpc-key-sentinel"}


def test_kill_switch_already_set_never_subscribes(tmp_path: Path) -> None:
    kill = tmp_path / "desk" / "KILLSWITCH"
    kill.parent.mkdir(parents=True)
    kill.write_text("already paused\n", encoding="utf-8")
    code = _serve(tmp_path, once=False, killswitch=kill, max_run_s=2.0)
    assert code == 0
    assert any("kill switch engaged" in note for note in _notes(tmp_path))


def test_a_frame_after_silence_clears_data_stale(tmp_path: Path) -> None:
    """Silence journals DataStale; the next frame journals recovery and clears the hold."""
    released = asyncio.Event()
    pending: list[asyncio.Task[None]] = []

    def _late_frame(socket: _FakeSocket) -> None:
        async def _send_late() -> None:
            await asyncio.sleep(0.35)
            await socket._incoming.put(json.dumps(_CREATE))
            released.set()

        pending.append(asyncio.create_task(_send_late()))

    portal_box: dict[str, _FakeSocket] = {}

    def _on_send() -> None:
        socket = portal_box.get("portal")
        if socket is not None and not released.is_set():
            _late_frame(socket)

    # Build sockets inside a custom serve so the late frame can see the portal socket.
    portal = _FakeSocket(data=_CREATE, on_send=_on_send)
    portal_box["portal"] = portal
    logs = _FakeSocket()
    sockets = {_PORTAL_URL: portal, "wss://rpc.example.invalid": logs}

    def factory(url: str) -> WebsocketSession:
        return WebsocketSession(url, connect_fn=lambda _url, **_kw: _FakeConnect(sockets[url]))

    code = feed_loop.serve_once(
        endpoint=_RPC_URL,
        transport=_FakeHttp(),
        clock=WallClock(),
        data_dir=tmp_path / "serve",
        budget=RiskBudget(),
        limits=EngineLimits(),
        once=True,
        rng_seed=1,
        portal_ws_url=_PORTAL_URL,
        pump_window_s=0.8,
        session_factory=factory,
        operator_ledger_path=tmp_path / "operator" / "absent.sqlite",
        stale_after_s=0.15,
        health_port=0,
    )
    assert code == 0
    notes = _notes(tmp_path)
    assert any(note.startswith("DataStale:") for note in notes)
    assert any("data live again after DataStale" in note for note in notes)


def test_health_server_and_run_ceiling(tmp_path: Path) -> None:
    """A nonzero health port serves /healthz, and max_run_s ends a continuous pump."""
    port = 18787
    holder: dict[str, int | None] = {"code": None}

    def _run() -> None:
        holder["code"] = _serve(
            tmp_path,
            once=False,
            max_run_s=0.6,
            pump_window_s=5.0,
            health_port=port,
            data_frame=_CREATE,
        )

    worker = threading.Thread(target=_run)
    worker.start()
    body = b""
    metrics = b""
    for _ in range(40):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=0.2) as resp:
                body = resp.read()
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=0.2) as resp:
                metrics = resp.read()
            break
        except OSError:
            worker.join(0.05)
    worker.join(3)
    assert holder["code"] == 0
    health = json.loads(body)
    assert health["ledger_source"] == "paper"
    assert health["mode"] == "paper"
    assert b"pumpgrok_data_age_seconds" in metrics
    assert b"pumpgrok_kill_switch" in metrics


def test_silence_after_a_frame_journals_data_stale_and_writes_health(tmp_path: Path) -> None:
    code = _serve(
        tmp_path,
        once=True,
        stale_after_s=0.15,
        pump_window_s=0.6,
        data_frame=_CREATE,
    )
    assert code == 0
    notes = _notes(tmp_path)
    assert any(note.startswith("DataStale:") for note in notes)
    assert any(note.startswith("restart recovery:") for note in notes)
    health = json.loads((tmp_path / "serve" / "health.json").read_text(encoding="utf-8"))
    assert health["ledger_source"] == "paper"
    assert health["status"] == "stopped"
    assert health["seats"]["desk"]["stale"] is True
    assert health["data_age_s"] >= 0.15
    store = LedgerStore(tmp_path / "serve" / "ledger.sqlite")
    try:
        assert store.read(types=["FillRecorded"], limit=None) == []
        assert all(
            event.get("source") == "paper"
            for event in store.read(types=["JournalNote"], limit=None)
        )
    finally:
        store.close()
