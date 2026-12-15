"""Watch-set eviction: a full book releases, and an open position stays pinned."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from pumpgrok.datafeed.feed_loop import WATCH_CAPACITY
from pumpgrok.datafeed.mintbook import MintBook
from pumpgrok.datafeed.watch_policy import WatchKeeper
from pumpgrok.datafeed.watchset import WatchSet
from pumpgrok.ledger.store import LedgerStore
from pumpgrok.replay.clock import FixtureClock
from pumpgrok.strategies.base import Intent
from pumpgrok.supervisor.intent_router import IntentRouter

_TS = "2026-12-15T12:00:00.000000Z"
_NOW = 1_700_000_000.0


def _book(capacity: int) -> tuple[WatchSet, MintBook, WatchKeeper]:
    watch = WatchSet(max_watched_mints=capacity)
    book = MintBook(watch=watch)
    return watch, book, WatchKeeper(book, max_age_s=900.0)


def test_rejected_mints_free_slots_and_the_next_mint_can_be_ticketed(tmp_path: Path) -> None:
    """More than WATCH_CAPACITY mints pass through; the next one is watched and ticketed."""
    watch, book, keeper = _book(WATCH_CAPACITY)
    first = [f"Mint{index:04d}xxxxxxxxxxxxxxxxxxxxxxxxxxxxx" for index in range(WATCH_CAPACITY)]
    for mint in first:
        assert book.admit_created(mint, _TS) is True
    late = "Mint0064xxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    assert book.admit_created(late, _TS) is False
    assert late not in watch

    released = keeper.maintain(now=_NOW, open_mints=(), rejected=first)
    assert len(released) == WATCH_CAPACITY
    assert book.admit_created(late, _TS) is True
    assert late in watch

    store = LedgerStore(str(tmp_path / "ledger.sqlite"))
    clock = FixtureClock(start=_NOW)
    placed: list[str] = []

    async def _place(request: object) -> dict[str, str]:
        placed.append(str(getattr(request, "mint", "")))
        return {"status": "filled"}

    try:
        router = IntentRouter(store=store, place=_place, clock=clock, autonomy="autonomous-paper")
        result = asyncio.run(
            router.route(
                Intent(
                    strategy_id="momentum_breakout",
                    side="buy",
                    mint=late,
                    size_lamports=1_000_000,
                    reason="breakout",
                )
            )
        )
    finally:
        store.close()
    assert result.status == "placed"
    assert result.ticket_id is not None
    assert result.ticket_id.startswith("SOL-")
    assert placed == [late]


def test_an_open_position_is_never_evicted() -> None:
    """Rejection, age-out, and a full candidate set leave the pinned mint watched."""
    watch, book, keeper = _book(WATCH_CAPACITY)
    held = "OpenMintxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    assert book.admit_created(held, _TS) is True
    others = [
        f"Cand{index:04d}xxxxxxxxxxxxxxxxxxxxxxxxxxxxx" for index in range(WATCH_CAPACITY - 1)
    ]
    for mint in others:
        assert book.admit_created(mint, _TS) is True
    assert watch.overflow == 0

    # Stamp admission in the past, then reject and age every candidate.
    keeper.maintain(now=_NOW, open_mints=(held,))
    assert held in watch.held
    released = keeper.maintain(
        now=_NOW + 900.0,
        open_mints=(held,),
        rejected=(*others, held),
    )
    assert held not in released
    assert held in watch
    assert held in watch.held
    assert all(mint not in watch for mint in others)

    # The freed slots admit a new mint. The open position is still held.
    newbie = "NewMintxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    assert book.admit_created(newbie, _TS) is True
    assert newbie in watch
    assert held in watch.held
    assert watch.degraded is False


def test_age_out_releases_a_quiet_candidate_and_not_an_open_mint() -> None:
    _watch, book, keeper = _book(2)
    assert book.admit_created("quiet", _TS) is True
    assert book.admit_created("open", _TS) is True
    keeper.maintain(now=_NOW, open_mints=("open",))
    released = keeper.maintain(now=_NOW + 900.0, open_mints=("open",))
    assert released == ("quiet",)
    assert "open" in book
    assert "quiet" not in book
    assert book.admit_created("next", _TS) is True


def test_cap_and_blank_mints_are_refused() -> None:
    watch, book, keeper = _book(2)
    assert keeper.book is book
    assert keeper.max_age_s == 900.0
    with pytest.raises(ValueError):
        WatchKeeper(book, max_age_s=0)
    with pytest.raises(ValueError):
        WatchKeeper(book, max_age_s=True)  # type: ignore[arg-type]
    keeper.pin_open(("", "held"))
    assert watch.held == ("held",)
    # A held mint that also shows up as rejected is released once.
    released = keeper.maintain(now=_NOW, open_mints=(), rejected=("held", "missing"))
    assert released == ("held",)
    assert "held" not in watch
