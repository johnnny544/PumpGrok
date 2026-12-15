"""Serve watch-set lifecycle: pin open positions and release the rest.

Portal creation admits every new mint until ``WatchSet`` is full, and a full
set drops later mints' trades (``LogsFeed`` ignores anything not watched).
Nothing else used to call ``MintBook.release`` or ``WatchSet.pin``, so the
book filled at capacity and stayed full.

This keeper is the serve's removal path:

- an open position is pinned first, so a later admission displaces a
  candidate and never the position;
- a buy the risk engine or the adapter refuses releases that mint;
- a mint with no open position ages out (default 15 minutes);
- a position close releases the mint.
"""

from __future__ import annotations

from collections.abc import Collection

from pumpgrok.datafeed.mintbook import MintBook

#: How long a candidate with no open position stays watched. Fifteen minutes
#: is long enough for a breakout to print and short enough that a quiet mint
#: frees its slot. Operators override it with
#: ``PUMPGROK_DATAFEED__CANDIDATE_MAX_AGE_S``.
WATCH_CANDIDATE_MAX_AGE_S = 900.0


class WatchKeeper:
    """Pin open mints and release rejected, closed, and aged-out candidates."""

    def __init__(self, book: MintBook, *, max_age_s: float = WATCH_CANDIDATE_MAX_AGE_S) -> None:
        if isinstance(max_age_s, bool) or not isinstance(max_age_s, (int, float)) or max_age_s <= 0:
            raise ValueError("watch candidate max age must be a positive number of seconds")
        self._book = book
        self._max_age_s = float(max_age_s)
        self._admitted_at: dict[str, float] = {}

    @property
    def book(self) -> MintBook:
        return self._book

    @property
    def max_age_s(self) -> float:
        return self._max_age_s

    def pin_open(self, mints: Collection[str]) -> None:
        """Hold every open mint. A pin never drops another held mint."""
        for mint in mints:
            if not mint:
                continue
            self._book.pin(mint)
            self._admitted_at.setdefault(mint, 0.0)

    def maintain(
        self,
        *,
        now: float,
        open_mints: Collection[str],
        rejected: Collection[str] = (),
    ) -> tuple[str, ...]:
        """Pin ``open_mints``, then release everything else that should leave.

        ``now`` is the clock's epoch seconds, the same base as admission
        stamps recorded on the first sweep that sees a candidate. An open
        mint is never released, even when it is also listed in ``rejected``
        or is older than the age cap. Returns the released mints in order.
        """
        open_set = {mint for mint in open_mints if mint}
        for mint in self._book.candidates:
            self._admitted_at.setdefault(mint, now)
        self.pin_open(open_set)
        released: list[str] = []
        seen: set[str] = set()
        for mint in self._book.held:
            if mint not in open_set:
                self._release(mint, released, seen)
        for mint in rejected:
            if mint and mint not in open_set:
                self._release(mint, released, seen)
        aged = [
            mint
            for mint in self._book.candidates
            if mint not in open_set and now - self._admitted_at.get(mint, now) >= self._max_age_s
        ]
        for mint in aged:
            self._release(mint, released, seen)
        return tuple(released)

    def _release(self, mint: str, released: list[str], seen: set[str]) -> None:
        if mint in seen or mint not in self._book:
            return
        self._book.release(mint)
        self._admitted_at.pop(mint, None)
        seen.add(mint)
        released.append(mint)
