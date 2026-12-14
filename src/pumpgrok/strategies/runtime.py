"""Strategy runtime with read-only contexts (STR-03).

:class:`StrategyRuntime` is the only entry point that drives strategies:
for each tape tick it calls ``on_tick`` on every registered strategy,
then ``decide`` once per strategy with a frozen context, and charges each
emitted :class:`~pumpgrok.strategies.base.Intent` against the strategy's
capital slice in the allocation. A buy the slice cannot fund is
dropped and is not charged: an exhausted slice is a quiet stand-down,
not a drive failure. :meth:`~pumpgrok.strategies.allocation.Allocation.spend`
still refuses an over-slice call (fail closed, never clamps, never
borrows across slices).
Hooks see the tape as of the current tick (prefix containment), so a
hook cannot observe a future tick through the context. Contexts are
frozen dataclasses, so mutation raises ``FrozenInstanceError``. The
runtime imports no Grok gateway, no engine agent, no network client,
and no timer; determinism comes from the tape, the allocation, and the
injected data only.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pumpgrok.strategies.allocation import Allocation
from pumpgrok.strategies.base import Intent, StrategyContext
from pumpgrok.strategies.tape import Tape, Tick

__all__ = ["StrategyRuntime"]


@dataclass(frozen=True)
class _RuntimeContext(StrategyContext):
    """Frozen context handed to hooks: tape snapshot, params, and now."""


class StrategyRuntime:
    """Drive strategies one tick at a time under slice accounting.

    Buy intents are charged only when the slice can pay the whole size.
    A buy larger than the lamports still in the slice is omitted from the
    returned intents and :meth:`Allocation.spend` is not called, so a
    later tick does not raise :class:`AllocationError` just because the
    budget is already used. Anything that does call ``spend`` past the
    slice still raises, and one strategy's slice is never borrowed to
    pay another's.
    """

    def __init__(
        self,
        tape: Tape,
        strategies: dict[str, Any],
        allocation: Allocation,
        params: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        if not strategies:
            raise ValueError("a runtime holds at least one strategy")
        self._tape = tape
        self._ticks: list[Tick] = list(tape.ticks)
        self._strategies = dict(strategies)
        self._allocation = allocation
        self._params = params or {}

    @property
    def tape(self) -> Tape:
        """The immutable tape being driven."""
        return self._tape

    def _drive(self, tick: Tick, index: int) -> list[Intent]:
        """Drive one tick at ``index``; charge slices; return its intents."""
        intents: list[Intent] = []
        prefix = tuple(self._ticks[: index + 1])
        for strategy_id, strategy in self._strategies.items():
            strategy.on_tick(tick)
            remaining = self._allocation.available(strategy_id)
            intent = strategy.decide(
                _RuntimeContext(
                    tape=prefix,
                    params=dict(self._params.get(strategy_id, {})),
                    now=tick.ts,
                    slice_remaining_lamports=remaining,
                )
            )
            if intent is None:
                continue
            if intent.strategy_id != strategy_id:
                raise ValueError(
                    f"strategy {strategy_id!r} emitted an intent for {intent.strategy_id!r}"
                )
            # A buy the slice cannot fund is a stand-down, not a failed
            # drive. The live serve journals every exception from step()
            # as "strategy drive failed"; requesting a spend of an empty
            # slice did that on every later breakout. spend() is not
            # called, so the slice is not clamped and not borrowed.
            if intent.side == "buy" and intent.size_lamports > remaining:
                continue
            self._allocation.spend(intent.strategy_id, intent.size_lamports)
            intents.append(intent)
        return intents

    def run(self) -> list[Intent]:
        """Drive every tick; charge slices; return intents in emit order."""
        intents: list[Intent] = []
        for index, tick in enumerate(self._tape.ticks):
            intents.extend(self._drive(tick, index))
        return intents

    def step(self, tick: Tick) -> list[Intent]:
        """Append one tick and drive it; return the intents it emits.

        The per-tick drive is :meth:`run`'s, unchanged: every strategy sees
        ``on_tick`` then ``decide`` with the tape prefix ending at this tick,
        and emitted intents are charged against the allocation. Ticks must
        arrive in non-decreasing ``ts`` order (the tape invariant); an
        out-of-order tick raises ValueError and is not appended.

        A runtime is driven one way or the other: ``run()`` for a fixed
        construction tape, ``step()`` from an empty tape (the live
        composition). Ticks supplied at construction are context for
        ``step()``'s prefixes; ``step()`` never re-drives them.
        """
        if self._ticks and tick.ts < self._ticks[-1].ts:
            raise ValueError("runtime ticks must be in non-decreasing ts order")
        self._ticks.append(tick)
        return self._drive(tick, len(self._ticks) - 1)
