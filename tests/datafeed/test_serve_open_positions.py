"""/healthz and health.json report the live paper position count.

The continuous paper desk used to copy ``open_positions`` from restart
recovery and never update it, so both surfaces stayed at 0 after a fill.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

from pumpgrok.datafeed import feed_loop
from pumpgrok.ledger.store import LedgerStore
from pumpgrok.replay.clock import FixtureClock, format_ts_utc

_MINT_A = "So11111111111111111111111111111111111111112"
_MINT_B = "Mint111111111111111111111111111111111111111"
_START = 1_767_225_600.0


def _watch() -> feed_loop._ServeWatch:
    return feed_loop._ServeWatch(stop=asyncio.Event(), started_mono=_START, last_health_mono=_START)


def _open(store: LedgerStore, clock: FixtureClock, mint: str, key: str) -> None:
    store.append(
        ts_utc=format_ts_utc(clock.now()),
        source="paper",
        correlation_id="test",
        idempotency_key=key,
        type="PositionOpened",
        payload={
            "source": "paper",
            "mint": mint,
            "price_entry": "0.00001",
            "token_units": 1_000,
            "cost_basis_lamports": 100_000,
            "opened_ts_utc": format_ts_utc(clock.now()),
            "symbol": "TST",
            "creator": "Creator1111111111111111111111111111111111",
            "ticket_id": "SOL-20260201-001",
            "score": "0.8",
        },
    )


def _close(store: LedgerStore, clock: FixtureClock, mint: str, key: str) -> None:
    store.append(
        ts_utc=format_ts_utc(clock.now()),
        source="paper",
        correlation_id="test",
        idempotency_key=key,
        type="PositionClosed",
        payload={
            "source": "paper",
            "mint": mint,
            "price_exit": "0.00001",
            "proceeds_lamports": 100_000,
            "realized_pnl_lamports": 0,
            "reason": "manual",
            "pnl_pct": "0",
            "hold_seconds": 0,
            "venue_tx_ref": "",
        },
    )


def test_health_open_positions_follow_the_paper_book(tmp_path: Path) -> None:
    clock = FixtureClock(_START)
    store = LedgerStore(tmp_path / "ledger.sqlite")
    store.set_meta("initial_equity_lamports", "10000000000")
    store.set_meta("source", "paper")
    watch = _watch()
    # The startup snapshot the old desk froze into health. The live count
    # must replace it as soon as the book changes.
    watch.open_positions = 0
    watch.count_open_positions = feed_loop._paper_position_counter(store, clock)
    try:
        assert (
            feed_loop._health_body(watch, autonomy="autonomous-paper", stopped=False)[
                "open_positions"
            ]
            == 0
        )
        _open(store, clock, _MINT_A, "open-a")
        _open(store, clock, _MINT_B, "open-b")
        body = feed_loop._health_body(watch, autonomy="autonomous-paper", stopped=False)
        assert body["open_positions"] == 2
        assert watch.open_positions == 2
        _close(store, clock, _MINT_A, "close-a")
        stopped = feed_loop._health_body(watch, autonomy="autonomous-paper", stopped=True)
        assert stopped["open_positions"] == 1
        assert stopped["status"] == "stopped"
    finally:
        store.close()


def test_health_keeps_the_last_count_when_the_fold_fails() -> None:
    watch = _watch()
    watch.open_positions = 3

    def _boom() -> int:
        raise OSError("unread")

    watch.count_open_positions = _boom
    body = feed_loop._health_body(watch, autonomy="manual-ticket", stopped=False)
    assert body["open_positions"] == 3


def test_health_without_a_counter_keeps_the_startup_snapshot() -> None:
    watch = _watch()
    watch.open_positions = 4
    body = feed_loop._health_body(watch, autonomy="manual-ticket", stopped=False)
    assert body["open_positions"] == 4
