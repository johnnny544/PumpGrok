"""An exhausted strategy slice is a quiet stand-down, not a failed drive.

The live serve journals every exception from the strategy step as
``strategy drive failed``. Once the slice was spent, every later breakout
raised ``over-slice spend: requested 350000000 of 0 remaining``. The
runtime must not request that spend, and the handler must not journal it.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

from pumpgrok.datafeed import feed_loop
from pumpgrok.events.models import Event, EventKind, FrozenPayload
from pumpgrok.ledger.store import LedgerStore
from pumpgrok.replay.clock import FixtureClock, format_ts_utc
from pumpgrok.strategies.allocation import Allocation
from pumpgrok.strategies.base import Intent, StrategyContext
from pumpgrok.strategies.runtime import StrategyRuntime
from pumpgrok.strategies.tape import Tape, Tick

_BASE_TS = 1_767_225_600.0
_SIZE = 350_000_000


class _AlwaysBuy:
    """Emits a full-size buy on every tick, ignoring the remaining slice."""

    def __init__(self, size: int) -> None:
        self._size = size

    @property
    def id(self) -> str:
        return "momentum_breakout"

    @property
    def BOUNDS(self) -> dict[str, tuple[int, int]]:
        return {}

    def version_id(self, params: dict[str, object]) -> str:
        return "momentum_breakout:test"

    def on_tick(self, tick: Tick) -> None:
        del tick

    def decide(self, context: StrategyContext) -> Intent | None:
        if not context.tape:
            return None
        tick = context.tape[-1]
        return Intent(
            strategy_id="momentum_breakout",
            side="buy",
            mint=tick.mint,
            size_lamports=self._size,
            reason="test",
        )


def _tick_event(mint: str, ts: float) -> Event:
    return Event(
        kind=EventKind.curve_tick,
        entity_id=mint,
        payload=FrozenPayload(
            {"mint": mint, "ts_utc": format_ts_utc(ts), "S": 30_000_000_000, "T": 1_000_000}
        ),
        occurred_at=format_ts_utc(ts),
    )


def _notes(store: LedgerStore) -> list[str]:
    texts: list[str] = []
    for row in store.read():
        payload: Any = row.get("payload")
        if isinstance(payload, dict) and payload.get("note_kind") == "note":
            texts.append(str(payload.get("text", "")))
    return texts


async def _drive(
    tmp_path: Path,
    *,
    slice_lamports: int,
    ticks: list[tuple[str, float]],
) -> tuple[list[Intent], Allocation, list[str]]:
    allocation = Allocation(max(slice_lamports, _SIZE), {"momentum_breakout": slice_lamports})
    runtime = StrategyRuntime(
        Tape.from_ticks([]),
        {"momentum_breakout": _AlwaysBuy(_SIZE)},
        allocation,
    )
    store = LedgerStore(tmp_path / "ledger.sqlite")
    routed: list[Intent] = []

    async def _route(intent: Intent) -> None:
        routed.append(intent)

    desk = SimpleNamespace(
        runtime=runtime,
        store=store,
        clock=FixtureClock(_BASE_TS),
        router=SimpleNamespace(route=_route),
    )
    handler = feed_loop._make_trader_handler({"desk": desk}, {}, {}, {})
    try:
        for mint, ts in ticks:
            await handler(_tick_event(mint, ts))
        notes = _notes(store)
    finally:
        store.close()
    return routed, allocation, notes


async def test_empty_slice_does_not_journal_a_drive_failure(tmp_path: Path) -> None:
    routed, allocation, notes = await _drive(
        tmp_path,
        slice_lamports=0,
        ticks=[("MintA", _BASE_TS + 1.0), ("MintB", _BASE_TS + 2.0)],
    )
    assert routed == []
    assert allocation.available("momentum_breakout") == 0
    assert not any("strategy drive failed" in text for text in notes)
    assert not any("over-slice" in text for text in notes)


async def test_a_slice_that_can_pay_still_routes_one_buy(tmp_path: Path) -> None:
    routed, allocation, notes = await _drive(
        tmp_path,
        slice_lamports=_SIZE,
        ticks=[("MintA", _BASE_TS + 1.0), ("MintB", _BASE_TS + 2.0)],
    )
    assert len(routed) == 1
    assert routed[0].mint == "MintA"
    assert routed[0].size_lamports == _SIZE
    assert allocation.available("momentum_breakout") == 0
    assert not any("strategy drive failed" in text for text in notes)
