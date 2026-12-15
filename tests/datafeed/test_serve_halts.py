"""Serve-loop halts fire without a buy, including while the loss-velocity breaker is open.

Buy vetting reaches the daily-loss step only after the breaker step. An open
``loss_velocity`` breaker refuses the buy first, so a book that is already
past the daily-loss fraction never halts unless the serve loop evaluates
halts itself. These tests drive that loop path: after a closing sell, on
the periodic timer, and not at all when the loss is under the fraction.
"""

from __future__ import annotations

import asyncio
import json
import random
from datetime import UTC, datetime
from pathlib import Path

import pytest

from pumpgrok.core.adapter import OrderRequest
from pumpgrok.core.ids import IdFactory
from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.datafeed import feed_loop
from pumpgrok.datafeed.feed_loop import (
    _evaluate_serve_halts,
    _run_exit_cycle,
    _ServeLoop,
    _ServeWatch,
)
from pumpgrok.datafeed.mintbook import MintBook
from pumpgrok.datafeed.watch_policy import WatchKeeper
from pumpgrok.datafeed.watchset import WatchSet
from pumpgrok.ledger.store import LedgerStore
from pumpgrok.replay.clock import FixtureClock, format_ts_utc
from pumpgrok.risk.engine import FLOOR_HALTED_DAILY, RiskEngine
from pumpgrok.risk.engine.constants import BUY_SEAT
from pumpgrok.risk.limits import EngineLimits
from pumpgrok.supervisor.exit_rules import RuleSell

START = datetime(2026, 12, 15, 12, 0, 0, tzinfo=UTC).timestamp()
EQUITY = 10_000_000_000
# 6% of day-start equity. The paper and live fractions both default to 5%.
OVER = -600_000_000
# 4% of day-start equity, under the 5% floor.
UNDER = -400_000_000
MINT = "So11111111111111111111111111111111111111112"


def _engine(store: LedgerStore, clock: FixtureClock) -> RiskEngine:
    return RiskEngine(
        store=store,
        budget=RiskBudget(),
        ids=IdFactory(clock, random.Random(11)),
        clock=clock,
        limits=EngineLimits(daily_loss_basis="realized"),
        autonomy="autonomous-paper",
        mode="paper",
        env={},
    )


def _append(
    store: LedgerStore,
    clock: FixtureClock,
    event_type: str,
    payload: dict[str, object],
    key: str,
) -> None:
    store.append(
        ts_utc=format_ts_utc(clock.now()),
        source="paper",
        correlation_id="test",
        idempotency_key=key,
        type=event_type,
        payload={"source": "paper", **payload},
    )


def _book_loss(store: LedgerStore, clock: FixtureClock, realized_pnl: int) -> None:
    """A closing sell's realized PnL, the row a paper fill appends on exit."""
    _append(
        store,
        clock,
        "PositionClosed",
        {
            "mint": MINT,
            "price_exit": "0.000005",
            "proceeds_lamports": EQUITY + realized_pnl,
            "realized_pnl_lamports": realized_pnl,
            "reason": "stop_loss",
        },
        f"close-{realized_pnl}",
    )


def _open_loss_velocity(store: LedgerStore, clock: FixtureClock) -> None:
    _append(
        store,
        clock,
        "BreakerTripped",
        {
            "breaker": "loss_velocity",
            "metric": "2pct-over-15min",
            "threshold": "0.02",
            "cooldown_s": 1800,
        },
        "trip-loss-velocity",
    )


def _loop(store: LedgerStore, clock: FixtureClock, engine: RiskEngine, health: Path) -> _ServeLoop:
    return _ServeLoop(
        watch=_ServeWatch(stop=asyncio.Event()),
        clock=clock,
        store=store,
        risk=engine,
        health_file=health,
        autonomy="autonomous-paper",
    )


def _buy(clock: FixtureClock, engine_ids: IdFactory) -> OrderRequest:
    return OrderRequest(
        ticket_id="SOL-20261215-001",
        mint=MINT,
        side="buy",
        decision_id=engine_ids.ulid(),
        size_lamports=200_000_000,
        max_slippage_bps=50,
        approval_id=f"apr-{engine_ids.ulid()}",
        correlation_id="test",
    )


class _Adapter:
    async def mark_open_positions(self) -> None:
        return None

    async def positions(self) -> list[object]:
        return []

    async def check_blind(self, mint: str, correlation_id: str) -> None:
        del mint, correlation_id
        return None


class _Rules:
    def __init__(self, sells: list[RuleSell]) -> None:
        self._sells = sells

    async def check(self, ts: float) -> list[RuleSell]:
        del ts
        return list(self._sells)


def _run_close(loop: _ServeLoop, store: LedgerStore, clock: FixtureClock) -> None:
    desk = type("Desk", (), {"store": store, "clock": clock})()
    root = type("Root", (), {"adapter": _Adapter(), "risk": loop.risk})()
    exit_box = {
        "rules": _Rules([RuleSell(mint=MINT, rule="stop_loss", status="filled", reason="")]),
        "poll_s": 15.0,
    }
    asyncio.run(_run_exit_cycle(desk, root, exit_box, clock.now(), loop))


def _halts(store: LedgerStore) -> list[dict[str, object]]:
    return list(store.read(types=["HaltSet"], limit=None))


def test_loss_velocity_open_and_realized_loss_halts_after_the_close_without_a_buy(
    tmp_path: Path,
) -> None:
    clock = FixtureClock(start=START)
    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
    store.set_meta("initial_equity_lamports", str(EQUITY))
    store.set_meta("source", "paper")
    health = tmp_path / "health.json"
    try:
        _open_loss_velocity(store, clock)
        _book_loss(store, clock, OVER)
        engine = _engine(store, clock)
        ids = IdFactory(clock, random.Random(3))
        # The buy path stops at the open breaker and never reaches the halt step.
        assert engine.check(_buy(clock, ids), seat=BUY_SEAT).reason == "breaker_open"
        assert _halts(store) == []
        assert store.read(types=["OrderPlaced"], limit=None) == []

        loop = _loop(store, clock, engine, health)
        _run_close(loop, store, clock)
        halts = _halts(store)
        assert len(halts) == 1
        payload = halts[0]["payload"]
        assert isinstance(payload, dict)
        assert payload["reason"] == "daily_loss"
        assert payload["detail"] == FLOOR_HALTED_DAILY
        body = json.loads(health.read_text(encoding="utf-8"))
        assert body["halted"] is True
        assert body["kill_switch"] is False
        assert body["status"] == "degraded"
        # The halt is the existing latch: a later buy is refused as halted, not as a new mechanism.
        assert engine.check(_buy(clock, ids), seat=BUY_SEAT).reason == "halted"
    finally:
        store.close()


def test_periodic_check_fires_the_halt_without_a_close_or_a_buy(tmp_path: Path) -> None:
    clock = FixtureClock(start=START)
    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
    store.set_meta("initial_equity_lamports", str(EQUITY))
    store.set_meta("source", "paper")
    health = tmp_path / "health.json"
    try:
        _book_loss(store, clock, OVER)
        engine = _engine(store, clock)
        loop = _loop(store, clock, engine, health)
        loop.watch.last_halt_eval_mono = clock.monotonic()
        assert _evaluate_serve_halts(loop, force=False) is None
        assert _halts(store) == []
        clock.advance_to(START + 59.0)
        assert _evaluate_serve_halts(loop, force=False) is None
        assert _halts(store) == []
        clock.advance_to(START + 60.0)
        assert _evaluate_serve_halts(loop, force=False) == "daily_loss"
        payload = _halts(store)[0]["payload"]
        assert isinstance(payload, dict)
        assert payload["reason"] == "daily_loss"
        body = json.loads(health.read_text(encoding="utf-8"))
        assert body["halted"] is True
        assert store.read(types=["OrderPlaced"], limit=None) == []
    finally:
        store.close()


def test_loss_under_the_fraction_does_not_halt(tmp_path: Path) -> None:
    clock = FixtureClock(start=START)
    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
    store.set_meta("initial_equity_lamports", str(EQUITY))
    store.set_meta("source", "paper")
    health = tmp_path / "health.json"
    try:
        _book_loss(store, clock, UNDER)
        engine = _engine(store, clock)
        loop = _loop(store, clock, engine, health)
        _run_close(loop, store, clock)
        clock.advance_to(START + 120.0)
        assert _evaluate_serve_halts(loop, force=False) is None
        assert _halts(store) == []
        assert loop.watch.risk_halted is False
        assert health.exists() is False
    finally:
        store.close()


def test_a_second_evaluation_reports_the_halt_already_latched(tmp_path: Path) -> None:
    clock = FixtureClock(start=START)
    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
    store.set_meta("initial_equity_lamports", str(EQUITY))
    store.set_meta("source", "paper")
    try:
        _book_loss(store, clock, OVER)
        loop = _loop(store, clock, _engine(store, clock), tmp_path / "health.json")
        assert _evaluate_serve_halts(loop, force=True) == "daily_loss"
        assert _evaluate_serve_halts(loop, force=True) == "already_active"
        assert loop.watch.risk_halted is True
    finally:
        store.close()


def test_halt_evaluation_failure_is_journaled_and_not_raised(tmp_path: Path) -> None:
    clock = FixtureClock(start=START)
    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
    store.set_meta("initial_equity_lamports", str(EQUITY))
    store.set_meta("source", "paper")

    class _Raising:
        def evaluate_halts(self, **_kwargs: object) -> str:
            raise RuntimeError("chain")

    try:
        loop = _loop(store, clock, _engine(store, clock), tmp_path / "health.json")
        loop.risk = _Raising()
        assert _evaluate_serve_halts(loop, force=True) is None
        notes = store.read(types=["JournalNote"], limit=None)
        assert any("halt evaluation failed" in str(note["payload"]) for note in notes)
        loop.risk = None
        assert _evaluate_serve_halts(loop, force=True) is None
    finally:
        store.close()


def test_a_failed_halt_note_does_not_raise(tmp_path: Path) -> None:
    clock = FixtureClock(start=START)

    class _Raising:
        def evaluate_halts(self, **_kwargs: object) -> str:
            raise RuntimeError("chain")

    class _Dead:
        def append(self, **_kwargs: object) -> None:
            raise OSError("full")

    loop = _loop(
        LedgerStore(str(tmp_path / "ledger.sqlite")),
        clock,
        _Raising(),  # type: ignore[arg-type]
        tmp_path / "health.json",
    )
    loop.store = _Dead()  # type: ignore[assignment]
    loop.risk = _Raising()
    assert _evaluate_serve_halts(loop, force=True) is None


def test_sweep_skips_when_open_positions_cannot_be_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = FixtureClock(start=START)
    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
    try:
        loop = _loop(store, clock, _engine(store, clock), tmp_path / "health.json")
        loop.keeper = WatchKeeper(MintBook(watch=WatchSet(max_watched_mints=2)))
        loop.watch.last_watch_sweep_mono = clock.monotonic()
        assert feed_loop._sweep_serve_watch(loop, force=False) == ()

        def _boom(_loop: _ServeLoop) -> tuple[str, ...]:
            raise RuntimeError("fold")

        monkeypatch.setattr(feed_loop, "_open_mint_names", _boom)
        assert feed_loop._sweep_serve_watch(loop, force=True) == ()
    finally:
        store.close()


def test_exit_cycle_without_rules_does_nothing(tmp_path: Path) -> None:
    clock = FixtureClock(start=START)
    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
    try:
        loop = _loop(store, clock, _engine(store, clock), tmp_path / "health.json")
        desk = type("Desk", (), {"store": store, "clock": clock})()
        root = type("Root", (), {"adapter": _Adapter(), "risk": loop.risk})()
        asyncio.run(_run_exit_cycle(desk, root, {}, clock.now(), None))
        asyncio.run(_run_exit_cycle(desk, root, {"rules": None, "poll_s": 15.0}, clock.now(), loop))
        assert _halts(store) == []
    finally:
        store.close()


def test_a_failed_exit_cycle_after_a_fill_still_halts(tmp_path: Path) -> None:
    clock = FixtureClock(start=START)
    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
    store.set_meta("initial_equity_lamports", str(EQUITY))
    store.set_meta("source", "paper")

    class _PositionsBoom(_Adapter):
        async def positions(self) -> list[object]:
            raise RuntimeError("positions")

    try:
        _book_loss(store, clock, OVER)
        loop = _loop(store, clock, _engine(store, clock), tmp_path / "health.json")
        desk = type("Desk", (), {"store": store, "clock": clock})()
        root = type("Root", (), {"adapter": _PositionsBoom(), "risk": loop.risk})()
        exit_box = {
            "rules": _Rules([RuleSell(mint=MINT, rule="stop_loss", status="filled", reason="")]),
            "poll_s": 15.0,
        }
        asyncio.run(_run_exit_cycle(desk, root, exit_box, clock.now(), loop))
        payload = _halts(store)[0]["payload"]
        assert isinstance(payload, dict)
        assert payload["reason"] == "daily_loss"
        notes = store.read(types=["JournalNote"], limit=None)
        assert any("exit cycle failed" in str(note["payload"]) for note in notes)
    finally:
        store.close()
