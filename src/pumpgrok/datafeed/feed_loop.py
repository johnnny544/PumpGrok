"""run --record session and live serve paper cycles.

The dataset recorder lives at the dataset directory. Portal and logs frames are
recorded before they are pumped, and the clock is pinned to the frame's arrival
ts for the whole pump, so each observation is stamped with that ts rather than
a later processing time. Exactly one config frame records the WatchSet capacity.
getTransaction responses are recorded by the JSON-RPC wrapper during the pump,
at that same ts.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import tempfile
from collections import OrderedDict, deque
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from contextlib import AbstractAsyncContextManager, closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, cast
from urllib.parse import urlsplit, urlunsplit

from pumpgrok.config.sections.engine import ExitsSettings
from pumpgrok.core.adapter import ExitRuleReason, OrderRequest, Side
from pumpgrok.core.errors import OrderRejectedError, OrderUnknownError
from pumpgrok.core.ids import IdFactory, bind_calling_seat
from pumpgrok.core.risk_budget import RiskBudget
from pumpgrok.datafeed import transport as feed_transport
from pumpgrok.datafeed.bridge import build_observation_bridge
from pumpgrok.datafeed.logs import PUMP_PROGRAM_ID, LogsFeed
from pumpgrok.datafeed.metadata import MetadataBook
from pumpgrok.datafeed.mintbook import MintBook
from pumpgrok.datafeed.portal import PortalFeed
from pumpgrok.datafeed.price import LivePriceSource
from pumpgrok.datafeed.readonly import ReadOnlyBoundary, ReadTransport
from pumpgrok.datafeed.resync import RollingWindowLimiter
from pumpgrok.datafeed.transport import Arrival, RecordingJsonRpc, read_arrivals
from pumpgrok.datafeed.watch_policy import WATCH_CANDIDATE_MAX_AGE_S, WatchKeeper
from pumpgrok.datafeed.watchset import WatchSet
from pumpgrok.engine.exits import EXIT_REASONS
from pumpgrok.events.constants import (
    BACKOFF_FACTOR,
    BACKOFF_INITIAL_S,
    BACKOFF_MAX_S,
    STALE_AFTER_S,
)
from pumpgrok.events.models import Event, EventKind
from pumpgrok.events.sources import SourceSupervisor
from pumpgrok.execution.curve_math import spot_price_scaled
from pumpgrok.execution.paper_adapter.models import CurveSnapshot
from pumpgrok.ledger.autonomy import read_autonomy
from pumpgrok.ledger.fold_cache import IncrementalFold
from pumpgrok.ledger.paths import PAPER_LEDGER_PATH
from pumpgrok.ledger.reducer import initial_state
from pumpgrok.ledger.store import LedgerInconsistent, LedgerStore
from pumpgrok.replay.clock import Clock, format_ts_utc, parse_ts_utc
from pumpgrok.replay.live_recorder import (
    CONFIG_STREAM,
    LOGS_STREAM,
    PORTAL_STREAM,
    LiveRecorder,
)
from pumpgrok.replay.rng import make_rng
from pumpgrok.replay.sources import FixtureCurveSource
from pumpgrok.risk.engine.constants import BUY_SEAT, SELL_SEAT
from pumpgrok.risk.engine.steps import HALT_ALREADY_ACTIVE
from pumpgrok.risk.killswitch import env_engaged
from pumpgrok.risk.limits import EngineLimits
from pumpgrok.strategies.base import Intent
from pumpgrok.strategies.tape import Tick
from pumpgrok.supervisor.exit_rules import ExitRules
from pumpgrok.supervisor.health import (
    HEALTH_FILE_INTERVAL_S,
    HealthServer,
    build_status,
    write_health_json,
)
from pumpgrok.supervisor.live_paper import (
    LivePaperDesk,
    LivePaperRoot,
    build_live_paper,
    build_live_paper_root,
)
from pumpgrok.supervisor.recovery import RecoveryError, recover

log = logging.getLogger(__name__)

# The WatchSet capacity a recording admits with. One config frame persists it.
WATCH_CAPACITY = 64

#: The serve desk's strategy set: the repo's canonical default strategy
#: with the backtest runner's canonical breakout threshold.
_SERVE_BREAKOUT_BPS = 100

#: How often the serve loop evaluates daily-loss and drawdown halts when no
#: position has just closed. A close evaluates immediately. Sixty seconds is
#: short against a halt that otherwise waits for the next buy, and long
#: enough that ``evaluate_halts`` (a ledger verify plus a fold) is not on
#: the per-tick path.
HALT_EVAL_INTERVAL_S = 60.0

#: How often the idle poll ages candidates out of the watch set. Rejection
#: and position close sweep immediately. Five seconds is well inside the
#: 15 minute age cap.
WATCH_SWEEP_INTERVAL_S = 5.0

#: Cap for the serve's ``live-ticks/feed.jsonl``. At the observed ~24 MB/min
#: this is about five minutes of raw frames, kept as the newest complete
#: lines. Sealed dataset recorders are not capped.
FEED_MAX_BYTES = 128 * 1024 * 1024

#: Sell statuses that booked a reduce or a close. The risk halt runs after
#: these, not after a rejected or unknown sell.
_POSITION_REDUCED = frozenset({"filled", "partial"})

#: ``evaluate_halts`` verdicts that mean a halt row was just appended.
_FRESH_HALT = frozenset({"daily_loss", "drawdown"})


def _serve_strategy_params(budget: RiskBudget) -> dict[str, dict[str, Any]]:
    """Serve strategy params, with the intent size derived from the budget.

    One serve trade risks the operator's per-trade fraction of the paper
    equity (``max_trade_fraction`` x ``paper_equity_lamports``, both from
    the operator overlay's [risk] block through Settings -- never a
    literal here). The size is passed to the strategy as a construction
    parameter; the risk engine still enforces every limit downstream
    (minimum trade, per-token cap, position limits), so a budget whose
    fraction of equity falls below the minimum trade is refused there,
    not silently rounded up.
    """
    size = int(budget.max_trade_fraction * budget.paper_equity_lamports)
    return {"momentum_breakout": {"breakout_bps": _SERVE_BREAKOUT_BPS, "size_lamports": size}}


_SERVE_CORRELATION_ID = "live-serve"


@dataclass
class _ServeWatch:
    """Mutable serve-loop facts the pump, the trader and the health body share."""

    stop: asyncio.Event
    stale: bool = False
    kill: bool = False
    stale_noted: bool = False
    kill_noted: bool = False
    last_frame_mono: float | None = None
    started_mono: float = 0.0
    data_age_s: float = 0.0
    open_positions: int = 0
    # Live paper-book count. None keeps the startup snapshot (recovery).
    count_open_positions: Callable[[], int] | None = None
    ledger_seq: int = 0
    last_health_mono: float = 0.0
    last_health_write: float = 0.0
    ready: bool = False
    # Risk halt (daily loss / drawdown), distinct from the kill-switch latch.
    # Set from evaluate_halts; never cleared because a kill switch flipped.
    risk_halted: bool = False
    # None until the first evaluation. Zero is a valid monotonic reading.
    last_halt_eval_mono: float | None = None
    last_watch_sweep_mono: float | None = None
    recovered_mints: tuple[str, ...] = ()
    open_fold: IncrementalFold = field(default_factory=IncrementalFold)


def _kill_engaged(path: Path | None) -> bool:
    """True when the operator latch file exists or ``PUMPGROK_KILLSWITCH`` is set.

    ``None`` means this serve was not asked to watch the desk latch (the
    historical record/serve callers). The env is read live so a file written
    by ``pumpgrok killswitch set`` stops the process on the next idle poll.
    """
    if path is None:
        return False
    if env_engaged(os.environ.get("PUMPGROK_KILLSWITCH")):
        return True
    return path.is_file()


def _paper_position_counter(store: LedgerStore, clock: Clock) -> Callable[[], int]:
    """Count open paper positions from the ledger, folding only new rows.

    The same definition recovery uses at startup: a position is open while
    its folded ``token_units`` are still positive. The cache is per serve,
    so a health read does not re-fold the whole book.
    """
    fold = IncrementalFold()

    def count() -> int:
        meta_equity = store.get_meta("initial_equity_lamports")
        initial = int(meta_equity) if meta_equity is not None else 0
        day = format_ts_utc(clock.now())[:10]
        state = fold.fold(
            store,
            genesis_key=("paper", initial, day),
            genesis=lambda: initial_state(
                source="paper", initial_equity_lamports=initial, day_utc=day
            ),
        )
        return sum(1 for pos in state.positions.values() if int(pos.token_units) > 0)

    return count


def _live_open_positions(watch: _ServeWatch) -> int:
    """Open paper positions now, or the last good count if the fold cannot be read."""
    counter = watch.count_open_positions
    if counter is None:
        return watch.open_positions
    try:
        count = counter()
    except Exception as exc:
        log.warning("open position count unreadable: %s", type(exc).__name__)
        return watch.open_positions
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        return watch.open_positions
    watch.open_positions = count
    return count


def _health_body(watch: _ServeWatch, *, autonomy: str, stopped: bool) -> dict[str, Any]:
    """One /healthz body for the continuous paper desk. ``ledger_source`` is paper."""
    elapsed = max(0.0, watch.last_health_mono - watch.started_mono)
    body = build_status(
        mode="paper",
        autonomy_level=autonomy,
        ledger_status="CONSISTENT",
        ledger_source="paper",
        kill_switch=watch.kill,
        seats={"desk": {"stale": watch.stale, "cycle": "live-paper"}},
        uptime_s=elapsed,
        open_positions=_live_open_positions(watch),
        halted=watch.kill or watch.risk_halted,
        data_age_s=watch.data_age_s,
        ledger_seq=watch.ledger_seq,
    )
    if stopped:
        body["status"] = "stopped"
    return body


def _serve_exposition(watch: _ServeWatch) -> bytes:
    """A small Prometheus text body: data age and the kill-switch gauge."""
    age = f"{watch.data_age_s:.3f}"
    kill = "1" if watch.kill else "0"
    text = (
        "# TYPE pumpgrok_data_age_seconds gauge\n"
        f'pumpgrok_data_age_seconds{{source="live-paper"}} {age}\n'
        "# TYPE pumpgrok_kill_switch gauge\n"
        f"pumpgrok_kill_switch {kill}\n"
    )
    return text.encode("utf-8")


def _write_serve_health(path: Path, watch: _ServeWatch, *, autonomy: str, stopped: bool) -> None:
    """Rewrite the health file. A failed write is logged and does not stop the desk."""
    try:
        write_health_json(str(path), _health_body(watch, autonomy=autonomy, stopped=stopped))
    except OSError as exc:
        log.warning("health.json write failed: %s", type(exc).__name__)


def _note_recovery(
    store: LedgerStore,
    clock: Clock,
    watch: _ServeWatch,
    *,
    max_hold_s: float,
    health_file: Path,
    autonomy: str,
    killswitch_path: Path | None,
) -> bool:
    """Journal open positions from the ledger. Return True if the kill switch stops startup."""
    try:
        restored = recover(store, clock, max_hold_s=max_hold_s)
    except RecoveryError as exc:
        raise LedgerInconsistent(str(exc)) from exc
    mints = " ".join(sorted(restored.open_positions))
    text = f"restart recovery: {len(restored.open_positions)} open positions"
    if mints:
        text = f"{text} {mints}"
    _append_serve_note(store, clock, "serve-recovery", text)
    watch.open_positions = len(restored.open_positions)
    watch.recovered_mints = tuple(sorted(restored.open_positions))
    watch.ledger_seq = store.count()
    watch.ready = True
    watch.last_health_mono = clock.monotonic()
    watch.last_health_write = watch.last_health_mono
    _write_serve_health(health_file, watch, autonomy=autonomy, stopped=False)
    if not _kill_engaged(killswitch_path):
        return False
    watch.kill = True
    watch.kill_noted = True
    _append_serve_note(store, clock, "serve-kill", "kill switch engaged; continuous paper stopped")
    return True


def _watch_hooks(
    store: LedgerStore,
    clock: Clock,
    watch: _ServeWatch,
    *,
    health_file: Path,
    autonomy: str,
    killswitch_path: Path | None,
    stale_after_s: float,
    on_periodic: Callable[[], None] | None = None,
) -> tuple[Callable[[], None], Callable[[], None]]:
    """Frame and idle hooks: clear or raise DataStale, and stop on the kill switch.

    ``on_periodic`` runs on every idle turn. The caller throttles halt
    evaluation and watch ageing inside it.
    """

    def on_frame() -> None:
        watch.last_frame_mono = clock.monotonic()
        watch.data_age_s = 0.0
        if not watch.stale:
            return
        watch.stale = False
        watch.stale_noted = False
        _append_serve_note(store, clock, "serve-live", "data live again after DataStale")

    def on_idle() -> None:
        now = clock.monotonic()
        watch.last_health_mono = now
        if watch.last_frame_mono is not None:
            watch.data_age_s = max(0.0, now - watch.last_frame_mono)
            _note_stale(store, clock, watch, stale_after_s)
        if _kill_engaged(killswitch_path) and not watch.kill_noted:
            watch.kill = True
            watch.kill_noted = True
            _append_serve_note(
                store, clock, "serve-kill", "kill switch engaged; continuous paper stopped"
            )
            watch.stop.set()
        if now - watch.last_health_write >= HEALTH_FILE_INTERVAL_S:
            watch.last_health_write = now
            watch.ledger_seq = store.count()
            _write_serve_health(health_file, watch, autonomy=autonomy, stopped=False)
        if on_periodic is not None:
            on_periodic()

    return on_frame, on_idle


def _note_stale(store: LedgerStore, clock: Clock, watch: _ServeWatch, stale_after_s: float) -> None:
    if watch.data_age_s <= stale_after_s or watch.stale_noted:
        return
    watch.stale = True
    watch.stale_noted = True
    _append_serve_note(
        store, clock, "serve-stale", f"DataStale: no live frame for {watch.data_age_s:.0f}s"
    )


def _health_server(clock: Clock, watch: _ServeWatch, autonomy: str) -> HealthServer:
    return HealthServer(
        clock,
        lambda: _health_body(watch, autonomy=autonomy, stopped=False),
        lambda: watch.ready,
        get_metrics=lambda: _serve_exposition(watch),
    )


def _serve_exit_rules(
    root: LivePaperRoot, clock: Clock, limits: EngineLimits, exit_settings: ExitsSettings
) -> ExitRules:
    """Exit rules over the live paper adapter. Sells are placed as the exit seat."""
    exit_ids = IdFactory(clock, make_rng())

    async def _place_serve_sell(mint: str, ticket: str, units: int, rule: str) -> dict[str, Any]:
        request = OrderRequest(
            ticket_id=ticket,
            mint=mint,
            side=Side.SELL,
            decision_id=exit_ids.ulid(),
            token_units=units,
            max_slippage_bps=limits.max_slippage_bps,
            approval_id=f"apr-{exit_ids.ulid()}",
            exit_reason=cast(ExitRuleReason, rule) if rule in EXIT_REASONS else None,
            correlation_id=_SERVE_CORRELATION_ID,
        )
        try:
            with bind_calling_seat(SELL_SEAT):
                fill = await root.adapter.place(request)
        except OrderUnknownError as exc:
            return {"status": "unknown", "reason": str(exc)}
        except OrderRejectedError as exc:
            return {"status": "rejected", "reason": str(exc)}
        return {"status": str(fill.status), "reason": fill.reason or ""}

    async def _close_serve_graduated(mint: str, last_s: int, last_t: int) -> dict[str, Any] | None:
        with bind_calling_seat(SELL_SEAT):
            return await root.adapter.close_on_graduation(
                mint, last_s=last_s, last_t=last_t, source="paper"
            )

    return ExitRules(
        store=root.store,
        curves=cast(FixtureCurveSource, _LiveCurveSource(root.prices)),
        exits=exit_settings,
        clock=clock,
        place_sell=_place_serve_sell,
        graduate=_close_serve_graduated,
    )


def _default_sessions(
    clock: Clock, headers: dict[str, str] | None
) -> Callable[[str], feed_transport.WebsocketSession]:
    def _session(url: str) -> feed_transport.WebsocketSession:
        return feed_transport.WebsocketSession(url, clock=clock, additional_headers=headers)

    return _session


def _ceiling_task(clock: Clock, seconds: float, stop: asyncio.Event) -> asyncio.Task[None]:
    async def _hit() -> None:
        await clock.sleep(seconds)
        stop.set()

    return asyncio.create_task(_hit())


def _halt_pump(
    stop: asyncio.Event | None,
    on_idle: Callable[[], None] | None,
    deadline: float,
    clock: PinnedClock,
) -> bool:
    """Run the idle hook, then report whether the pump should leave its loop."""
    if on_idle is not None:
        on_idle()
    if stop is not None and stop.is_set():
        return True
    return deadline - clock.monotonic() <= 0


def _operator_autonomy(
    operator_ledger_path: Path,
) -> Literal["manual-ticket", "autonomous-paper"]:
    """Read the operator autonomy level once from the operator ledger.

    The level lives in the operator ledger (``var/ledger.sqlite``), never in
    the serve data dir's own ledger. An absent operator ledger means the
    operator has never set a level: the level is ``manual-ticket`` and the
    read does not create the file.
    """
    if not operator_ledger_path.exists():
        return "manual-ticket"
    with closing(LedgerStore(operator_ledger_path)) as store:
        level = read_autonomy(store)
    return "autonomous-paper" if level == "autonomous-paper" else "manual-ticket"


def _append_serve_note(store: LedgerStore, clock: Clock, key: str, text: str) -> None:
    """Append one serve-path journal note (the intent router's row shape)."""
    ts_utc = format_ts_utc(clock.now())
    store.append(
        ts_utc=ts_utc,
        source="paper",
        correlation_id=_SERVE_CORRELATION_ID,
        idempotency_key=f"{key}|{ts_utc}",
        type="JournalNote",
        payload={
            "source": "paper",
            "seat": "desk",
            "note_kind": "note",
            "text": text,
            "refs": [],
        },
    )


def _journal_serve_refusal(store: LedgerStore, clock: Clock, intent: Intent, reason: str) -> None:
    """Record a serve-path refusal as a journal row, never silently."""
    _append_serve_note(
        store,
        clock,
        f"serve-refusal|{intent.strategy_id}|{intent.mint}|{intent.side}|{intent.size_lamports}",
        (
            f"intent refused {intent.strategy_id} {intent.side} "
            f"{intent.mint} {intent.size_lamports}: {reason}"
        ),
    )


class _LiveCurveSource:
    """The exit rules' curve source over the root's live price source.

    ``curve`` is the price source's own fail-closed read (no fresh live
    observation, no quote). ``last_open_reserves`` remembers the newest
    non-complete snapshot this source returned per mint -- the live
    analogue of the fixture source's last open tick, used to close a
    graduated position at its last pre-graduation reserves.
    """

    def __init__(self, prices: LivePriceSource) -> None:
        self._prices = prices
        self._last_open: OrderedDict[str, tuple[int, int]] = OrderedDict()

    async def curve(self, mint: str) -> CurveSnapshot | None:
        snapshot = await self._prices.curve(mint)
        if snapshot is not None and not snapshot.complete:
            # Bounded like the price source's own maps: the desk watches a
            # bounded set, but churn over a long serve would otherwise grow
            # this per-mint memory with the whole mint universe. Eviction
            # is least-recently-stored, the ReservesCache pattern; a mint
            # whose last open reserves were evicted simply has none, and
            # the exit rules treat that as no quote, never as a price.
            self._last_open[mint] = (snapshot.s_lamports, snapshot.t_units)
            self._last_open.move_to_end(mint)
            while len(self._last_open) > _MAX_OBSERVATIONS:
                self._last_open.popitem(last=False)
        return snapshot

    def last_open_reserves(self, mint: str) -> tuple[int, int] | None:
        return self._last_open.get(mint)


@dataclass
class _ServeLoop:
    """Facts the exit cycle and the idle poll share when they evaluate halts.

    ``keeper`` is filled once the portal watch book exists. Until then a
    sweep is a no-op; halt evaluation only needs the risk engine.
    """

    watch: _ServeWatch
    clock: Clock
    store: LedgerStore
    risk: Any
    health_file: Path
    autonomy: str
    keeper: WatchKeeper | None = None


def _open_mint_names(loop: _ServeLoop) -> tuple[str, ...]:
    """Mints with a positive token balance, folding only new ledger rows."""
    store = loop.store
    meta_equity = store.get_meta("initial_equity_lamports")
    initial = int(meta_equity) if meta_equity is not None else 0
    day = format_ts_utc(loop.clock.now())[:10]
    state = loop.watch.open_fold.fold(
        store,
        genesis_key=("paper", initial, day),
        genesis=lambda: initial_state(source="paper", initial_equity_lamports=initial, day_utc=day),
    )
    return tuple(mint for mint, pos in state.positions.items() if int(pos.token_units) > 0)


def _halt_eval_due(watch: _ServeWatch, now: float, *, force: bool) -> bool:
    if force or watch.last_halt_eval_mono is None:
        return True
    return now - watch.last_halt_eval_mono >= HALT_EVAL_INTERVAL_S


def _evaluate_serve_halts(loop: _ServeLoop, *, force: bool) -> str | None:
    """Run ``RiskEngine.evaluate_halts`` and mirror a fresh halt into health.

    The same call the buy pipeline uses at the daily-loss step: it appends
    one ``HaltSet`` (idempotent per reason and UTC day) and does not clear
    a kill switch. A forced call follows a position close. Otherwise the
    serve evaluates on ``HALT_EVAL_INTERVAL_S``. Returns the engine verdict,
    or None when the interval has not elapsed or the engine cannot be read.
    """
    now = loop.clock.monotonic()
    if not _halt_eval_due(loop.watch, now, force=force):
        return None
    loop.watch.last_halt_eval_mono = now
    risk = loop.risk
    if risk is None or not hasattr(risk, "evaluate_halts"):
        return None
    try:
        verdict = risk.evaluate_halts(source="paper", correlation_id=_SERVE_CORRELATION_ID)
    except Exception as exc:  # a failed check is recorded, never raised
        log.warning("serve halt evaluation failed: %s", type(exc).__name__)
        try:
            _append_serve_note(
                loop.store,
                loop.clock,
                "serve-halt",
                f"halt evaluation failed: {exc}",
            )
        except Exception:
            log.warning("serve halt failure note was not written")
        return None
    was_halted = loop.watch.risk_halted
    loop.watch.risk_halted = verdict in _FRESH_HALT or verdict == HALT_ALREADY_ACTIVE
    if verdict in _FRESH_HALT or loop.watch.risk_halted != was_halted:
        loop.watch.last_health_mono = loop.clock.monotonic()
        _write_serve_health(loop.health_file, loop.watch, autonomy=loop.autonomy, stopped=False)
    return verdict if isinstance(verdict, str) else None


def _sweep_serve_watch(
    loop: _ServeLoop, *, force: bool, rejected: tuple[str, ...] = ()
) -> tuple[str, ...]:
    """Pin open positions and release rejected, closed, and aged-out mints."""
    keeper = loop.keeper
    if keeper is None:
        return ()
    now_mono = loop.clock.monotonic()
    last_sweep = loop.watch.last_watch_sweep_mono
    if force or last_sweep is None:
        due = True
    else:
        elapsed = now_mono - last_sweep
        due = elapsed >= WATCH_SWEEP_INTERVAL_S
    if not due and not rejected:
        return ()
    loop.watch.last_watch_sweep_mono = now_mono
    try:
        open_mints = _open_mint_names(loop)
    except Exception as exc:
        log.warning("watch sweep skipped; open positions unreadable: %s", type(exc).__name__)
        return ()
    released = keeper.maintain(now=loop.clock.now(), open_mints=open_mints, rejected=rejected)
    if released:
        log.info("watch released %d mint(s)", len(released))
    return released


def _finish_exit_watch(loop: _ServeLoop | None, *, closed: bool) -> None:
    """After an exit cycle: halt if something closed, then refresh the watch."""
    if loop is None:
        return
    try:
        if closed:
            _evaluate_serve_halts(loop, force=True)
        _sweep_serve_watch(loop, force=True)
    except Exception as exc:
        log.warning("serve exit watch follow-up failed: %s", type(exc).__name__)


async def _run_exit_cycle(
    desk: LivePaperDesk,
    root: LivePaperRoot,
    exit_box: dict[str, Any],
    ts: float,
    loop: _ServeLoop | None = None,
) -> None:
    """One serve exit cycle at tick time ``ts``; journaled, never raised.

    Throttled by the exit settings' poll interval: at most one cycle per
    ``stop_loss_poll_seconds`` of tick time. A cycle refreshes the marks
    through the adapter's combined mark path (the replay cycle's order:
    marks first, so the sell's risk evaluation sees fresh marks and the
    trailing-stop peaks persist), then runs one exit-rules pass, then
    asks the adapter to blind-flatten any position that has had no price
    for the blind window (``blind_max_s``): a mint that went quiet would
    otherwise strand forever -- the exit rules cannot price it and the
    risk engine refuses every new buy while its book is unmarked. Sells
    the rules place land in the ledger through the paper adapter; each
    is journaled here as well, so the serve's own record shows them.
    A filled or partial sell, and a blind flatten, are position closes:
    the daily-loss and drawdown halts are evaluated immediately after
    them, the same ``evaluate_halts`` the buy pipeline uses.
    """
    rules = exit_box.get("rules")
    if rules is None:
        return
    last = exit_box.get("last_check")
    if last is not None and ts - last < exit_box["poll_s"]:
        return
    exit_box["last_check"] = ts
    blind_closed: list[str] = []
    sells: list[Any] = []
    closed = False
    try:
        await root.adapter.mark_open_positions()
        sells = list(await rules.check(ts))
        closed = any(str(sell.status) in _POSITION_REDUCED for sell in sells)
        for position in await root.adapter.positions():
            row = await root.adapter.check_blind(
                position.mint, correlation_id=_SERVE_CORRELATION_ID
            )
            if row is not None:
                blind_closed.append(position.mint)
                closed = True
    except Exception as exc:  # a failed cycle is recorded, never raised
        _finish_exit_watch(loop, closed=closed)
        _append_serve_note(
            desk.store,
            desk.clock,
            f"serve-exit|{ts}",
            f"exit cycle failed: {exc}",
        )
        return
    for mint in blind_closed:
        _append_serve_note(
            desk.store,
            desk.clock,
            f"serve-exit|{mint}|blind_flatten|{ts}",
            f"exit blind_flatten {mint}: closed at last good after the blind window",
        )
    for sell in sells:
        _append_serve_note(
            desk.store,
            desk.clock,
            f"serve-exit|{sell.mint}|{sell.rule}|{ts}",
            f"exit {sell.rule} {sell.mint}: {sell.status} {sell.reason}".rstrip(),
        )
    _finish_exit_watch(loop, closed=closed)


def _step_in_order(desk: LivePaperDesk, order: dict[str, Any], tick: Tick) -> list[Intent] | None:
    """Step one tick, or drop it (counted and journaled) if it is out of order.

    Returns the runtime's intents, or None when the tick's ts is older than
    the last stepped ts. The caller holds the drive lock, so the check and
    the step are atomic against concurrent deliveries.
    """
    last_ts = order["last_tick_ts"]
    if last_ts is not None and tick.ts < last_ts:
        order["dropped_out_of_order"] += 1
        _append_serve_note(
            desk.store,
            desk.clock,
            f"serve-drive-drop|{tick.mint}|{tick.ts}",
            (
                f"out-of-order tick dropped for {tick.mint}: ts {tick.ts} "
                f"is before last stepped ts {last_ts}; "
                f"dropped total {order['dropped_out_of_order']}"
            ),
        )
        return None
    intents: list[Intent] = desk.runtime.step(tick)
    order["last_tick_ts"] = tick.ts
    return intents


def _make_trader_handler(
    desk_box: dict[str, LivePaperDesk],
    root_box: dict[str, LivePaperRoot],
    exit_box: dict[str, Any],
    order_box: dict[str, Any] | None = None,
    watch: _ServeWatch | None = None,
    *,
    loop_box: dict[str, _ServeLoop] | None = None,
) -> Callable[[Event], Awaitable[None]]:
    """Build the serve's bus handler: curve ticks drive the trading desk.

    The root is built with this handler before the desk exists (the desk is
    composed over the root), so both are late-bound through their boxes and
    a delivery before composition lands is a no-op. The handler never
    raises: a failed drive or a failed placement is journaled instead of
    failing the bus delivery. After the tick's intents are routed, the
    same tick drives one throttled exit cycle (marks + exit rules), so
    positions the serve opens can also close here.

    Tick ordering (SPE-41347 follow-up): the runtime requires globally
    non-decreasing tick timestamps, but the bus delivers curve ticks on
    per-mint P2 lanes, so deliveries for different mints race and a tick
    stamped earlier than the last stepped tick can arrive after it (the
    fix-package live proof journaled exactly one such "strategy drive
    failed: runtime ticks must be in non-decreasing ts order"). The guard
    lives here, at the handler boundary: deliveries are serialised on one
    lock, a tick older than the last stepped ts is dropped -- never
    silently: it is counted in ``order_box`` (``last_tick_ts`` /
    ``dropped_out_of_order``) and journaled -- and the runtime's own
    non-decreasing invariant is not relaxed.
    """
    order: dict[str, Any] = order_box if order_box is not None else {}
    order.setdefault("last_tick_ts", None)
    order.setdefault("dropped_out_of_order", 0)
    drive_lock = asyncio.Lock()
    loops = loop_box if loop_box is not None else {}

    def _loop() -> _ServeLoop | None:
        return loops.get("loop")

    async def _trade_on_tick(event: Event) -> None:
        """Drive the strategy runtime from one bus event; never raise.

        Only curve ticks carry prices. A tick becomes a strategy Tick priced
        by the canonical conversion (:func:`spot_price_scaled`, the same one
        the backtest runner uses); the runtime's intents are routed, and a
        placement failure is journaled as a refusal in the router's own
        shape instead of failing the bus delivery.
        """
        if event.kind is not EventKind.curve_tick:
            return
        desk = desk_box.get("desk")
        if desk is None:
            return
        payload = event.payload
        mint = str(payload["mint"])
        root = root_box.get("root")
        try:
            units = int(payload["T"])
            if units <= 0:
                return
            tick = Tick(
                ts=parse_ts_utc(str(payload["ts_utc"])),
                mint=mint,
                price_lamports=spot_price_scaled(int(payload["S"]), units),
            )
            # Read the curve through the root's price source, as a seat's
            # price read would: the read returns the current snapshot and,
            # through the source's observer, warms the reserves cache the
            # risk engine's liquidity floor consults. Without a read the
            # cache stays cold and every buy fails that floor closed.
            if root is not None:
                await root.prices.curve(mint)
            async with drive_lock:
                intents = _step_in_order(desk, order, tick)
                if intents is None:
                    return
        except Exception as exc:  # a failed drive is recorded, never raised
            _append_serve_note(
                desk.store,
                desk.clock,
                f"serve-drive|{mint}",
                f"strategy drive failed for {mint}: {exc}",
            )
            return
        await _route_or_hold(desk, intents, watch, _loop())
        if root is not None:
            await _run_exit_cycle(desk, root, exit_box, tick.ts, _loop())

    return _trade_on_tick


async def _route_or_hold(
    desk: LivePaperDesk,
    intents: list[Intent],
    watch: _ServeWatch | None,
    loop: _ServeLoop | None = None,
) -> None:
    """Route intents, or journal buy refusals while data is stale or the kill switch is set.

    Sells still route: a kill switch stops new entries and the process, and a
    stale feed must not open a position, but an exit that can still be priced
    is allowed through. The pump's idle poll is what ends the process.
    """
    if watch is None or not (watch.kill or watch.stale):
        await _route_intents(desk, intents, loop)
        return
    reason = "kill switch" if watch.kill else "DataStale"
    held = [intent for intent in intents if intent.side == "buy"]
    selling = [intent for intent in intents if intent.side != "buy"]
    for intent in held:
        _journal_serve_refusal(desk.store, desk.clock, intent, reason)
    if selling:
        await _route_intents(desk, selling, loop)


def _watch_rejection(loop: _ServeLoop | None, intent: Intent, reason: str) -> None:
    """Release a buy the strategy router or the risk engine refused.

    A kill-switch or stale-data hold is not a rejection of the mint: the
    mint stays watched so a later clear can still trade it. A below-autonomy
    refusal is the same kind of hold. An open position is never released.
    """
    if loop is None or intent.side != "buy":
        return
    if reason.startswith("below autonomous-paper"):
        return
    if reason in ("kill switch", "DataStale"):
        return
    _sweep_serve_watch(loop, force=True, rejected=(intent.mint,))


async def _route_intents(
    desk: LivePaperDesk, intents: list[Intent], loop: _ServeLoop | None = None
) -> None:
    """Route each intent through the desk's router as the buy seat; never raise."""
    for intent in intents:
        try:
            # Placement is the sniper seat's paper write: the adapter's
            # risk evaluation reads the calling seat, and buys may only
            # come from BUY_SEAT, so bind it for the route, exactly as
            # the seat runtime binds it around the exec.place tool.
            with bind_calling_seat(BUY_SEAT):
                result = await desk.router.route(intent)
            if loop is not None and result.status == "placed":
                _sweep_serve_watch(loop, force=True)
            elif result.status == "refused":
                _watch_rejection(loop, intent, result.reason)
        except Exception as exc:  # a failed placement is a recorded refusal
            _journal_serve_refusal(desk.store, desk.clock, intent, f"place failed: {exc}")
            _watch_rejection(loop, intent, f"place failed: {exc}")


_POLL_S = 0.05
_RATE_LIMIT = 10_000
_RATE_WINDOW_S = 10.0
_MAX_AGE_S = 10.0
# Fresh-mint observation capacity for one serve/record window. The desk
# watches at most WATCH_CAPACITY (64) mints, so 256 residents cover the
# whole watch set with 4x headroom for burst churn inside a 10 s window,
# while staying a hard memory bound (each resident is one small frame).
# At the bound the price source evicts the stalest mint instead of
# raising, so no burst can kill the serve through this map.
_MAX_OBSERVATIONS = 256
_INBOX_DEPTH = 16


class PinnedClock:
    """A clock whose ``now`` stays at the frame arrival ts until ``release``."""

    def __init__(self, inner: Clock) -> None:
        self._inner = inner
        self._pinned: float | None = None

    def pin(self, ts: float) -> None:
        self._pinned = ts

    def release(self) -> None:
        self._pinned = None

    def now(self) -> float:
        if self._pinned is not None:
            return self._pinned
        return self._inner.now()

    def monotonic(self) -> float:
        return self._inner.monotonic()

    def utc_iso(self) -> str:
        return format_ts_utc(self.now())

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)

    def timeout(self, seconds: float) -> AbstractAsyncContextManager[None]:
        return self._inner.timeout(seconds)


def recorder_factory(dataset_dir: Path, *, clock: Clock) -> LiveRecorder:
    """Default dataset recorder. Tests replace this to log call order."""
    return LiveRecorder(dataset_dir, clock=clock)


def _ws_url(endpoint: str) -> str:
    """The websocket form of an https RPC endpoint. Query and userinfo are dropped."""
    parts = urlsplit(endpoint)
    scheme = "wss" if parts.scheme == "https" else parts.scheme
    return urlunsplit((scheme, parts.netloc, parts.path, "", ""))


def _portal_allowed(payload: dict[str, object], mints: frozenset[str] | None) -> bool:
    """True when the portal frame may be admitted. A filter drops every other mint."""
    if mints is None:
        return True
    mint = payload.get("mint")
    return isinstance(mint, str) and mint in mints


class _PushFrames:
    """One frame is pushed, then pump_once reads it. An empty pull is a programming error."""

    def __init__(self) -> None:
        self._pending: deque[object] = deque()

    def push(self, frame: object) -> None:
        self._pending.append(frame)

    async def next_frame(self) -> object:
        if not self._pending:
            raise AssertionError("pump_once with no pushed frame")
        return self._pending.popleft()

    async def reconnect(self) -> None:
        return None


async def _no_event_consumers(_event: Event) -> None:
    """Curve ticks reach the dataset through the recorder, not an event consumer."""


def _refuse_dead_letter(event: Event) -> None:
    raise RuntimeError(f"record session has no dead-letter sink for {event.kind}")


def _take_next(inboxes: dict[str, asyncio.Queue[Arrival]], last: str) -> Arrival | None:
    """The next queued arrival. The socket after ``last`` goes first, so a burst on one socket
    yields to the other on every turn."""
    other = LOGS_STREAM if last == PORTAL_STREAM else PORTAL_STREAM
    for stream in (other, last):
        inbox = inboxes[stream]
        if not inbox.empty():
            return inbox.get_nowait()
    return None


async def _wait_for_arrival(wake: asyncio.Event, clock: PinnedClock, seconds: float) -> None:
    """Wait until a reader queues an arrival, or ``seconds`` pass on ``clock``."""
    try:
        async with clock.timeout(seconds):
            await wake.wait()
    except TimeoutError:
        return


async def _aclose(agen: AsyncIterator[object]) -> None:
    """Close an async generator. aiter() is typed as AsyncIterator, which has no aclose."""
    close = getattr(agen, "aclose", None)
    if close is None:
        return
    await close()


async def _apply(
    feed: PortalFeed | LogsFeed,
    frames: _PushFrames,
    payload: dict[str, object],
) -> None:
    frames.push(payload)
    await feed.pump_once()


async def _pump(
    *,
    clock: PinnedClock,
    arrivals: Clock,
    deadline: float,
    portal: PortalFeed,
    logs: LogsFeed,
    recorder: LiveRecorder,
    portal_frames: _PushFrames,
    logs_frames: _PushFrames,
    portal_socket: AsyncIterator[object],
    logs_socket: AsyncIterator[object],
    mints: frozenset[str] | None,
    stop: asyncio.Event | None = None,
    on_frame: Callable[[], None] | None = None,
    on_idle: Callable[[], None] | None = None,
) -> None:
    """Feed each arrival to its feed, alternating between sockets, until the deadline or both end.

    Each socket is drained by its own reader task into its own bounded inbox. When both have
    arrivals queued, the turn passes to the other socket, so a burst on one cannot run ahead
    of the other. A quiet poll never cancels a socket. A frame is recorded and pumped while the
    clock is pinned to its arrival ts, and the pin releases before the next arrival is taken.

    ``stop`` ends the pump on the next idle (kill switch or SIGTERM). ``on_frame`` runs
    when a payload arrives, before it is pumped. ``on_idle`` runs when both inboxes
    are empty, before the short wait.
    """
    wake = asyncio.Event()
    inboxes: dict[str, asyncio.Queue[Arrival]] = {
        PORTAL_STREAM: asyncio.Queue(maxsize=_INBOX_DEPTH),
        LOGS_STREAM: asyncio.Queue(maxsize=_INBOX_DEPTH),
    }
    readers = [
        asyncio.create_task(
            read_arrivals(
                portal_socket,
                stream=PORTAL_STREAM,
                now=arrivals.now,
                inbox=inboxes[PORTAL_STREAM],
                wake=wake,
            )
        ),
        asyncio.create_task(
            read_arrivals(
                logs_socket,
                stream=LOGS_STREAM,
                now=arrivals.now,
                inbox=inboxes[LOGS_STREAM],
                wake=wake,
            )
        ),
    ]
    open_streams = {PORTAL_STREAM, LOGS_STREAM}
    last = LOGS_STREAM
    try:
        while open_streams:
            if _halt_pump(stop, on_idle, deadline, clock):
                break
            remaining = deadline - clock.monotonic()
            arrival = _take_next(inboxes, last)
            if arrival is None:
                await _wait_for_arrival(wake, clock, min(_POLL_S, remaining))
                wake.clear()
                continue
            last = arrival.stream
            payload = arrival.payload
            if payload is None:
                if arrival.failure is not None:
                    raise arrival.failure
                open_streams.discard(arrival.stream)
                continue
            clock.pin(arrival.ts)
            try:
                if on_frame is not None:
                    on_frame()
                recorder.record_frame({"stream": arrival.stream, "payload": payload})
                if arrival.stream != PORTAL_STREAM:
                    await _apply(logs, logs_frames, payload)
                elif _portal_allowed(payload, mints):
                    await _apply(portal, portal_frames, payload)
            finally:
                clock.release()
    finally:
        for reader in readers:
            reader.cancel()
        await asyncio.gather(*readers, return_exceptions=True)
        await _aclose(portal_socket)
        await _aclose(logs_socket)


async def _pump_feeds(
    *,
    once: bool,
    deadline: float,
    pinned: PinnedClock,
    arrivals: Clock,
    portal: PortalFeed,
    logs: LogsFeed,
    recorder: LiveRecorder,
    portal_frames: _PushFrames,
    logs_frames: _PushFrames,
    portal_socket: AsyncIterator[object],
    logs_socket: AsyncIterator[object],
    stop: asyncio.Event,
    on_frame: Callable[[], None],
    on_idle: Callable[[], None],
) -> None:
    """Pump until the deadline, or until stop, and on a continuous serve until a signal."""
    pump = _pump(
        clock=pinned,
        arrivals=arrivals,
        deadline=deadline,
        portal=portal,
        logs=logs,
        recorder=recorder,
        portal_frames=portal_frames,
        logs_frames=logs_frames,
        portal_socket=portal_socket,
        logs_socket=logs_socket,
        mints=None,
        stop=stop,
        on_frame=on_frame,
        on_idle=on_idle,
    )
    if once:
        await pump
        return
    await _pump_until_stopped(pump)


async def _record_session(
    dataset_dir: Path,
    *,
    duration_s: float,
    mints: frozenset[str] | None,
    clock: Clock,
    transport: ReadTransport,
    recorder_factory: Callable[..., LiveRecorder],
    endpoint: str,
    budget: RiskBudget,
    limits: EngineLimits,
    rng_seed: int,
    max_age_s: float,
    max_observations: int,
    portal_ws_url: str,
) -> Path:
    pinned = PinnedClock(clock)
    recorder = recorder_factory(dataset_dir, clock=pinned)
    recorder.record_frame({"stream": CONFIG_STREAM, "payload": {"watch_capacity": WATCH_CAPACITY}})
    rpc = RecordingJsonRpc(endpoint, transport, recorder, pinned)
    started = pinned.monotonic()
    deadline = started + duration_s
    with tempfile.TemporaryDirectory() as scratch:
        scratch_path = Path(scratch)
        root = await build_live_paper_root(
            mode="paper",
            endpoint=endpoint,
            transport=rpc,
            clock=pinned,
            rng_seed=rng_seed,
            data_dir=scratch_path,
            budget=budget,
            limits=limits,
            max_age_s=max_age_s,
            max_observations=max_observations,
        )
        try:
            boundary = ReadOnlyBoundary(endpoint=endpoint, transport=rpc)
            limiter = RollingWindowLimiter(pinned, limit=_RATE_LIMIT, window_s=_RATE_WINDOW_S)
            watch = WatchSet(max_watched_mints=WATCH_CAPACITY)
            mintbook = MintBook(watch=watch)
            bridge = build_observation_bridge(
                clock=pinned,
                handler=_no_event_consumers,
                dlq=_refuse_dead_letter,
                recorder=recorder,
                price=root.prices,
            )
            portal_frames, logs_frames = _PushFrames(), _PushFrames()
            cursor = scratch_path / "feed-cursor.sqlite"
            with closing(SourceSupervisor(pinned, make_rng(rng_seed), path=cursor)) as supervisor:
                # One metadata book per session, shared by both feeds: the
                # portal feed deposits creation evidence, the logs feed
                # deposits buyer evidence and stamps it onto recorded ticks.
                metadata = MetadataBook()
                portal = PortalFeed(
                    boundary=boundary,
                    frames=portal_frames,
                    clock=pinned,
                    supervisor=supervisor,
                    mintbook=mintbook,
                    bridge=bridge,
                    limiter=limiter,
                    metadata=metadata,
                )
                logs = LogsFeed(
                    boundary=boundary,
                    frames=logs_frames,
                    clock=pinned,
                    supervisor=supervisor,
                    watch=watch,
                    bridge=bridge,
                    limiter=limiter,
                    metadata=metadata,
                )
                await _pump(
                    clock=pinned,
                    arrivals=clock,
                    deadline=deadline,
                    portal=portal,
                    logs=logs,
                    recorder=recorder,
                    portal_frames=portal_frames,
                    logs_frames=logs_frames,
                    portal_socket=feed_transport.open_websocket(
                        portal_ws_url, stream=PORTAL_STREAM
                    ),
                    logs_socket=feed_transport.open_websocket(
                        _ws_url(endpoint), stream=LOGS_STREAM
                    ),
                    mints=mints,
                )
            recorder.seal(portal.gaps, logs.gaps)
        finally:
            root.close()
    return dataset_dir


def record_session(
    dataset_dir: Path,
    *,
    duration_s: float,
    mints: frozenset[str] | None,
    clock: Clock,
    transport: ReadTransport,
    recorder_factory: Callable[..., LiveRecorder],
    endpoint: str,
    budget: RiskBudget,
    limits: EngineLimits,
    rng_seed: int = 0,
    max_age_s: float = _MAX_AGE_S,
    max_observations: int = _MAX_OBSERVATIONS,
    portal_ws_url: str | None = None,
) -> Path:
    """Record a paper session into ``dataset_dir`` and seal it.

    Runs for ``duration_s`` on ``clock``, or until both frame sources end.
    Returns the sealed directory.
    """
    if isinstance(duration_s, bool) or not isinstance(duration_s, (int, float)) or duration_s <= 0:
        raise ValueError("duration_s must be positive")
    portal_url = portal_ws_url if portal_ws_url is not None else _ws_url(endpoint)
    return asyncio.run(
        _record_session(
            dataset_dir,
            duration_s=float(duration_s),
            mints=mints,
            clock=clock,
            transport=transport,
            recorder_factory=recorder_factory,
            endpoint=endpoint,
            budget=budget,
            limits=limits,
            rng_seed=rng_seed,
            max_age_s=max_age_s,
            max_observations=max_observations,
            portal_ws_url=portal_url,
        )
    )


async def _paper_cycle(root: object) -> None:
    """One paper cycle: the two portal subscriptions and one logs subscription."""
    boundary = root.boundary  # type: ignore[attr-defined]
    await boundary.portal("subscribeNewToken")
    await boundary.portal("subscribeMigration")
    await boundary.rpc(
        "logsSubscribe",
        [{"mentions": [PUMP_PROGRAM_ID]}, {"commitment": "confirmed"}],
    )


async def _until_stopped(root: object, clock: Clock) -> None:
    """Subscribe once, then wait until SIGTERM or SIGINT.

    The subscriptions are sent once. The wait only checks for a stop signal, so repeated
    cycles never stack server-side subscriptions.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError, ValueError):
            continue
        installed.append(sig)
    try:
        await _paper_cycle(root)
        while not stop.is_set():
            await clock.sleep(1.0)
    finally:
        for sig in installed:
            loop.remove_signal_handler(sig)


# How long one ``--once`` serve cycle pumps live frames after subscribing.
_ONCE_PUMP_WINDOW_S = 30.0


async def _pump_until_stopped(pump: Coroutine[Any, Any, None]) -> None:
    """Run the serve pump until SIGTERM or SIGINT, or until the pump itself ends."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError, ValueError):
            continue
        installed.append(sig)
    pump_task = asyncio.create_task(pump)
    stop_task = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait({pump_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        if pump_task.done() and not pump_task.cancelled():
            failure = pump_task.exception()
            if failure is not None:
                raise failure
    finally:
        pump_task.cancel()
        stop_task.cancel()
        await asyncio.gather(pump_task, stop_task, return_exceptions=True)
        for sig in installed:
            loop.remove_signal_handler(sig)


async def _subscribe_with_retry(
    portal: PortalFeed,
    logs: LogsFeed,
    *,
    clock: PinnedClock,
    deadline: float | None,
) -> None:
    """Subscribe both feeds, retrying transport failures with backoff.

    A provider outage at startup must not kill the serve: from 2026-12-04
    11:55 UTC PumpPortal's websocket backend answered HTTP 502 and every
    serve start died at ``portal.subscribe()``, looping under systemd
    while the provider was down. The serve instead stays up and retries
    on the shared backoff shape (BACKOFF_INITIAL_S x BACKOFF_FACTOR,
    capped at BACKOFF_MAX_S) until the provider returns. ``deadline``
    bounds the retries for a bounded (``--once``) serve; a continuous
    serve passes None and retries until success or shutdown. Boundary
    refusals that are configuration errors (ValueError) are never
    retried, and cancellation always propagates.
    """
    delay = BACKOFF_INITIAL_S
    while True:
        try:
            await portal.subscribe()
            await logs.subscribe()
            return
        except asyncio.CancelledError:
            raise
        except ValueError:
            raise
        except Exception:
            if deadline is not None and clock.monotonic() >= deadline:
                raise
            log.warning("serve subscription failed; retrying in %.1fs", delay)
            await clock.sleep(delay)
            delay = min(delay * BACKOFF_FACTOR, BACKOFF_MAX_S)


async def _subscribe_and_pump(
    *,
    root: LivePaperRoot,
    routed: feed_transport.RoutedReadTransport,
    clock: Clock,
    data_dir: Path,
    rng_seed: int,
    once: bool,
    pump_window_s: float | None,
    serve_watch: _ServeWatch,
    health_file: Path,
    autonomy: str,
    killswitch_path: Path | None,
    stale_after_s: float,
    health_host: str,
    health_port: int,
    max_run_s: float | None,
    started: dict[str, Any],
    loop: _ServeLoop | None = None,
    watch_candidate_max_age_s: float = WATCH_CANDIDATE_MAX_AGE_S,
) -> None:
    """Subscribe both feeds and pump until the window, a signal, or the kill switch."""
    pinned = PinnedClock(clock)
    mint_watch = WatchSet(max_watched_mints=WATCH_CAPACITY)
    mintbook = MintBook(watch=mint_watch)
    if loop is not None:
        loop.keeper = WatchKeeper(mintbook, max_age_s=watch_candidate_max_age_s)
        loop.keeper.pin_open(serve_watch.recovered_mints)
    metadata = MetadataBook()
    limiter = RollingWindowLimiter(pinned, limit=_RATE_LIMIT, window_s=_RATE_WINDOW_S)
    portal_frames, logs_frames = _PushFrames(), _PushFrames()
    with (
        closing(
            SourceSupervisor(
                pinned, make_rng(rng_seed), path=data_dir / "portal-feed-cursor.sqlite"
            )
        ) as portal_supervisor,
        closing(
            SourceSupervisor(pinned, make_rng(rng_seed), path=data_dir / "logs-feed-cursor.sqlite")
        ) as logs_supervisor,
    ):
        portal = PortalFeed(
            boundary=root.boundary,
            frames=portal_frames,
            clock=pinned,
            supervisor=portal_supervisor,
            mintbook=mintbook,
            bridge=root.bridge,
            limiter=limiter,
            metadata=metadata,
        )
        logs = LogsFeed(
            boundary=root.boundary,
            frames=logs_frames,
            clock=pinned,
            supervisor=logs_supervisor,
            watch=mint_watch,
            bridge=root.bridge,
            limiter=limiter,
            metadata=metadata,
        )
        window = _ONCE_PUMP_WINDOW_S if pump_window_s is None else pump_window_s

        def _on_periodic() -> None:
            if loop is None:
                return
            _evaluate_serve_halts(loop, force=False)
            _sweep_serve_watch(loop, force=False)

        on_frame, on_idle = _watch_hooks(
            root.store,
            clock,
            serve_watch,
            health_file=health_file,
            autonomy=autonomy,
            killswitch_path=killswitch_path,
            stale_after_s=stale_after_s,
            on_periodic=_on_periodic,
        )
        if health_port > 0:
            server = _health_server(clock, serve_watch, autonomy)
            started["server"] = server
            await server.start(health_host, health_port)
        if max_run_s is not None:
            started["ceiling"] = _ceiling_task(clock, max_run_s, serve_watch.stop)
        await _subscribe_with_retry(
            portal,
            logs,
            clock=pinned,
            deadline=pinned.monotonic() + window if once else None,
        )
        await _pump_feeds(
            once=once,
            deadline=pinned.monotonic() + window if once else float("inf"),
            pinned=pinned,
            arrivals=clock,
            portal=portal,
            logs=logs,
            recorder=root.bridge.recorder,
            portal_frames=portal_frames,
            logs_frames=logs_frames,
            portal_socket=routed.portal_frames(),
            logs_socket=routed.logs_frames(),
            stop=serve_watch.stop,
            on_frame=on_frame,
            on_idle=on_idle,
        )


async def _serve(
    *,
    endpoint: str,
    transport: ReadTransport,
    clock: Clock,
    data_dir: Path,
    budget: RiskBudget,
    limits: EngineLimits,
    once: bool,
    rng_seed: int,
    max_age_s: float,
    max_observations: int,
    portal_ws_url: str | None = None,
    pump_window_s: float | None = None,
    session_factory: Callable[[str], feed_transport.WebsocketSession] | None = None,
    operator_ledger_path: Path = PAPER_LEDGER_PATH,
    exits: ExitsSettings | None = None,
    api_key: str = "",
    killswitch_path: Path | None = None,
    health_host: str = "127.0.0.1",
    health_port: int = 0,
    health_path: Path | None = None,
    stale_after_s: float = STALE_AFTER_S,
    max_run_s: float | None = None,
    watch_candidate_max_age_s: float = WATCH_CANDIDATE_MAX_AGE_S,
) -> None:
    """Serve the live-data paper desk: subscribe on the sockets, then pump them.

    The subscriptions are websocket-only methods, so the boundary's transport is
    the routed one: portal subscriptions go over the PumpPortal socket, the logs
    subscription over the RPC websocket, and plain RPC reads over HTTP. Frames
    arriving on the two sockets are pumped through the same PortalFeed/LogsFeed
    pair the recorder composes, into the live paper root's bridge.

    The serve also trades on paper (OD-04, human:Ove 2026-12-01): the bridge's
    bus carries each curve tick to the trader handler, which steps the strategy
    runtime and routes its intents through the intent router into the root's
    paper adapter. The autonomy level is read once, here, from the operator
    ledger and passed to both the router and the root's risk engine; below
    ``autonomous-paper`` every intent is refused and journaled, and no order is
    placed. The same ticks drive the exit cycle: marks through the adapter and
    one exit-rules pass under the operator's exit settings (``exits``, the
    Settings [exits] block; defaults when not passed), with rule sells placed
    through the root's paper adapter as the exit seat -- the replay cycle's
    machinery, composed over live curves instead of fixture curves.
    """
    portal_url = portal_ws_url if portal_ws_url is not None else _ws_url(endpoint)
    headers = {"x-api-key": api_key} if api_key else None
    factory = session_factory if session_factory is not None else _default_sessions(clock, headers)
    routed = feed_transport.RoutedReadTransport(
        http=transport,
        portal=factory(portal_url),
        logs=factory(_ws_url(endpoint)),
    )
    rpc = RecordingJsonRpc(endpoint, routed, None, clock)
    autonomy = _operator_autonomy(operator_ledger_path)
    exit_settings = exits if exits is not None else ExitsSettings()
    desk_box: dict[str, LivePaperDesk] = {}
    root_box: dict[str, LivePaperRoot] = {}
    exit_box: dict[str, Any] = {"poll_s": exit_settings.stop_loss_poll_seconds}
    # Tick-ordering guard state for the trader handler: last stepped ts and
    # the out-of-order drop counter (journal notes carry the same facts).
    order_box: dict[str, Any] = {"last_tick_ts": None, "dropped_out_of_order": 0}
    serve_watch = _ServeWatch(stop=asyncio.Event(), started_mono=clock.monotonic())
    health_file = health_path if health_path is not None else data_dir / "health.json"
    loop_box: dict[str, _ServeLoop] = {}

    root = await build_live_paper_root(
        mode="paper",
        endpoint=endpoint,
        transport=rpc,
        clock=clock,
        rng_seed=rng_seed,
        data_dir=data_dir,
        budget=budget,
        limits=limits,
        max_age_s=max_age_s,
        max_observations=max_observations,
        handler=_make_trader_handler(
            desk_box, root_box, exit_box, order_box, serve_watch, loop_box=loop_box
        ),
        autonomy=autonomy,
        killswitch_path=killswitch_path,
    )
    root.bridge.recorder.cap_feed_bytes(FEED_MAX_BYTES)
    root_box["root"] = root
    # Health reads the paper book on every /healthz and health.json write.
    # Recovery's startup snapshot is only the fallback if that read fails.
    serve_watch.count_open_positions = _paper_position_counter(root.store, clock)
    started: dict[str, Any] = {"server": None, "ceiling": None}
    try:
        # The trading desk over the root's store and adapter. Its runtime and
        # router are the trading path; order placement reads prices through
        # the root's own price source inside the root's adapter. The desk's
        # own price source shares the root's health supervisor and is not on
        # the placement path.
        desk_box["desk"] = build_live_paper(
            mode="paper",
            store=root.store,
            clock=clock,
            place=root.adapter.place,
            desk_budget_lamports=budget.paper_equity_lamports,
            params=_serve_strategy_params(budget),
            autonomy=autonomy,
            price_health=root.health,
        )

        exit_box["rules"] = _serve_exit_rules(root, clock, limits, exit_settings)
        if _note_recovery(
            root.store,
            clock,
            serve_watch,
            max_hold_s=exit_settings.max_hold_seconds,
            health_file=health_file,
            autonomy=autonomy,
            killswitch_path=killswitch_path,
        ):
            return
        loop_box["loop"] = _ServeLoop(
            watch=serve_watch,
            clock=clock,
            store=root.store,
            risk=root.risk,
            health_file=health_file,
            autonomy=autonomy,
        )
        await root.bridge.bus.start()
        await _subscribe_and_pump(
            root=root,
            routed=routed,
            clock=clock,
            data_dir=data_dir,
            rng_seed=rng_seed,
            once=once,
            pump_window_s=pump_window_s,
            serve_watch=serve_watch,
            health_file=health_file,
            autonomy=autonomy,
            killswitch_path=killswitch_path,
            stale_after_s=stale_after_s,
            health_host=health_host,
            health_port=health_port,
            max_run_s=max_run_s,
            started=started,
            loop=loop_box["loop"],
            watch_candidate_max_age_s=watch_candidate_max_age_s,
        )
    finally:
        ceiling = started["ceiling"]
        server = started["server"]
        if ceiling is not None:
            ceiling.cancel()
            await asyncio.gather(ceiling, return_exceptions=True)
        if server is not None:
            await server.stop()
        serve_watch.last_health_mono = clock.monotonic()
        _write_serve_health(health_file, serve_watch, autonomy=autonomy, stopped=True)
        await root.bridge.bus.shutdown()
        root.close()
        await routed.aclose()


def serve_once(
    *,
    endpoint: str,
    transport: ReadTransport,
    clock: Clock,
    data_dir: Path,
    budget: RiskBudget,
    limits: EngineLimits,
    once: bool = True,
    rng_seed: int = 0,
    max_age_s: float = _MAX_AGE_S,
    max_observations: int = _MAX_OBSERVATIONS,
    portal_ws_url: str | None = None,
    pump_window_s: float | None = None,
    session_factory: Callable[[str], feed_transport.WebsocketSession] | None = None,
    operator_ledger_path: Path = PAPER_LEDGER_PATH,
    exits: ExitsSettings | None = None,
    api_key: str = "",
    killswitch_path: Path | None = None,
    health_host: str = "127.0.0.1",
    health_port: int = 0,
    health_path: Path | None = None,
    stale_after_s: float = STALE_AFTER_S,
    max_run_s: float | None = None,
    watch_candidate_max_age_s: float = WATCH_CANDIDATE_MAX_AGE_S,
) -> int:
    """Build the live-data paper root, subscribe on the sockets and pump live frames.

    ``once`` subscribes and pumps for one bounded window (``pump_window_s``,
    default :data:`_ONCE_PUMP_WINDOW_S`). Without it, the pump runs until
    SIGTERM, SIGINT, or the operator kill switch. Returns 0.

    ``operator_ledger_path`` is where the operator autonomy level is read
    from (once, at startup); it defaults to the canonical paper ledger path
    and is never written by the serve. ``exits`` carries the operator's
    exit settings (the Settings [exits] block); the model defaults apply
    when it is not passed. ``api_key`` is sent as an ``x-api-key`` header on
    the read-only RPC sockets and is never logged. ``killswitch_path`` is the
    desk latch (``var/desk/KILLSWITCH``); when it is set the serve journals
    the stop and returns. A silence longer than ``stale_after_s`` after a
    live frame journals ``DataStale`` and refuses new buys until a frame
    returns. Startup reconciles open positions from the serve ledger.
    """
    asyncio.run(
        _serve(
            endpoint=endpoint,
            transport=transport,
            clock=clock,
            data_dir=data_dir,
            budget=budget,
            limits=limits,
            once=once,
            rng_seed=rng_seed,
            max_age_s=max_age_s,
            max_observations=max_observations,
            portal_ws_url=portal_ws_url,
            pump_window_s=pump_window_s,
            session_factory=session_factory,
            operator_ledger_path=operator_ledger_path,
            exits=exits,
            api_key=api_key,
            killswitch_path=killswitch_path,
            health_host=health_host,
            health_port=health_port,
            health_path=health_path,
            stale_after_s=stale_after_s,
            max_run_s=max_run_s,
            watch_candidate_max_age_s=watch_candidate_max_age_s,
        )
    )
    return 0
