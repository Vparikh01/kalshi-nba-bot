"""Raw -> curated Parquet for one UTC day, with L2 book reconstruction and validation.

    uv run python -m knba.data.curate --date 2026-11-27

Book rules (Kalshi orderbook_delta semantics, docs/decisions.md D7):
* ``yes_dollars_fp`` levels are YES bids, ``no_dollars_fp`` levels are NO bids (NO-leg prices).
  Best YES ask = $1 - best NO bid.
* ``orderbook_snapshot`` replaces both sides of that market's book and makes it valid.
* ``orderbook_delta`` adds ``delta_fp`` at one level; a level at or below zero is removed.
* A ``gap`` on the orderbook channel, a ``terminal_error`` on it, or any connect/disconnect
  marks every book invalid until that market's next snapshot, and writes a ``kind="invalid"``
  row to ``book_events`` for each book that was valid. Invalid books are excluded from
  validation instead of counted as matches.

Top-of-book validation: every ``ticker`` message is compared to the reconstructed book.
* ``match_exact``: equal to the book state at the ticker's receive time.
* ``match_window``: equal to some valid book state within +/- ``curate.tob_window_ms``. This uses
  data after the ticker and is for validation only; it is never a model feature.
PLAN M1 gate: window match rate > 99.5% over valid checks.

End-of-day books are checkpointed to ``curated/kalshi/book_state/<date>.json.gz`` and used to seed
the next day, so books stay known across midnight on a long-lived connection.
"""

from __future__ import annotations

import argparse
import bisect
import gzip
import heapq
import json
import logging
import os
from collections import Counter
from collections.abc import Iterable, Iterator
from datetime import date as date_cls
from datetime import datetime, timedelta
from pathlib import Path

import polars as pl

from knba.config import AppConfig, load_config
from knba.data.schemas import TABLES, frame
from knba.money import ONE_DOLLAR, parse_price, parse_size
from knba.recorder.writer import iter_raw

log = logging.getLogger(__name__)
GATE_TOB_MATCH = 0.995


class Book:
    __slots__ = ("known", "no", "valid", "yes")

    def __init__(self) -> None:
        self.yes: dict[int, int] = {}
        self.no: dict[int, int] = {}
        self.valid = False
        self.known = False

    def top(self) -> tuple[int, int, int, int]:
        """(yes_bid, yes_bid_size, yes_ask, yes_ask_size); empty side -> 0 bid / $1 ask."""
        if self.yes:
            yb = max(self.yes)
            yes_bid, yes_bid_size = yb, self.yes[yb]
        else:
            yes_bid, yes_bid_size = 0, 0
        if self.no:
            nb = max(self.no)
            yes_ask, yes_ask_size = ONE_DOLLAR - nb, self.no[nb]
        else:
            yes_ask, yes_ask_size = ONE_DOLLAR, 0
        return yes_bid, yes_bid_size, yes_ask, yes_ask_size

    def to_json(self) -> dict:
        return {
            "yes": sorted(self.yes.items()),
            "no": sorted(self.no.items()),
            "valid": self.valid,
            "known": self.known,
        }

    @classmethod
    def from_json(cls, d: dict) -> Book:
        b = cls()
        b.yes = {int(p): int(s) for p, s in d["yes"]}
        b.no = {int(p): int(s) for p, s in d["no"]}
        b.valid, b.known = bool(d["valid"]), bool(d["known"])
        return b


def _levels(levels: list | None) -> dict[int, int]:
    out: dict[int, int] = {}
    for price, size in levels or []:
        s = parse_size(size)
        if s > 0:
            out[parse_price(price)] = s
    return out


class Curator:
    def __init__(self, *, window_ms: int = 1000, seed: dict[str, Book] | None = None) -> None:
        self.window_ns = window_ms * 1_000_000
        self.books: dict[str, Book] = seed or {}
        self.rows: dict[str, list[dict]] = {k: [] for k in TABLES}
        self.counts: Counter[str] = Counter()
        self._seen_frames: set[tuple[str, int]] = set()
        self._seen_trades: set[str] = set()
        self._history: dict[str, tuple[list[int], list[tuple[int, int, bool]]]] = {}
        self._checks: list[tuple[int, str, int, int, int]] = []  # (row idx, market, t, bid, ask)

    # -------------------------------------------------------------- helpers
    def _book(self, market: str) -> Book:
        b = self.books.get(market)
        if b is None:
            b = self.books[market] = Book()
        return b

    def _invalid_row(self, t: int, market: str) -> None:
        # Explicit marker so replays (sim/engine.py) know the book is unknown until a snapshot.
        self.rows["book_events"].append(
            {
                "recv_ns": t,
                "conn": None,
                "n": None,
                "market": market,
                "kind": "invalid",
                "side": None,
                "price": None,
                "delta": None,
                "size_after": None,
                "seq": None,
                "clock": None,
                "exch_ts_ms": None,
            }
        )

    def _invalidate_all(self, why: str, t: int) -> None:
        for m, b in self.books.items():
            if b.valid:
                self._invalid_row(t, m)
            b.valid = False
        self.counts[f"invalidate.{why}"] += 1

    def _emit_top(self, t: int, market: str, b: Book) -> None:
        bid, bsz, ask, asz = b.top()
        valid = b.valid and b.known
        self.rows["top_of_book"].append(
            {
                "recv_ns": t,
                "market": market,
                "yes_bid": bid,
                "yes_bid_size": bsz,
                "yes_ask": ask,
                "yes_ask_size": asz,
                "valid": valid,
            }
        )
        times, states = self._history.setdefault(market, ([], []))
        if not states or states[-1] != (bid, ask, valid):
            times.append(t)
            states.append((bid, ask, valid))

    # -------------------------------------------------------------- record dispatch
    def process(self, rec: dict) -> None:
        kind = rec.get("kind")
        t = rec["recv_ns"]
        if kind == "event":
            ev = rec.get("event")
            reconnect = ev in ("connect", "disconnect", "close")
            book_gap = ev in ("gap", "terminal_error") and rec.get("channel") == "orderbook_delta"
            if reconnect or book_gap:
                self._invalidate_all(ev, t)
            return
        if kind is not None or "raw" not in rec:
            return
        key = (rec.get("conn") or "", int(rec.get("n") or 0))
        if key in self._seen_frames:
            self.counts["dup_frames"] += 1
            return
        self._seen_frames.add(key)
        try:
            msg = json.loads(rec["raw"])
        except json.JSONDecodeError:
            self.counts["bad_json"] += 1
            return
        mtype = msg.get("type")
        body = msg.get("msg") or {}
        self.counts[f"msg.{mtype}"] += 1
        handler = {
            "orderbook_snapshot": self._snapshot,
            "orderbook_delta": self._delta,
            "ticker": self._ticker,
            "trade": self._trade,
            "market_lifecycle_v2": self._lifecycle,
            "event_lifecycle": self._lifecycle,
        }.get(mtype)
        if handler is not None:
            try:
                handler(t, rec, msg, body)
            except (KeyError, ValueError, TypeError) as e:
                self.counts[f"bad.{mtype}"] += 1
                log.debug("bad %s message: %r", mtype, e)

    def _base(self, t, rec, msg, body, kind) -> dict:
        return {
            "recv_ns": t,
            "conn": rec.get("conn"),
            "n": rec.get("n"),
            "market": body["market_ticker"],
            "kind": kind,
            "seq": msg.get("seq"),
            "clock": body.get("clock"),
            "exch_ts_ms": body.get("ts_ms"),
        }

    def _snapshot(self, t, rec, msg, body) -> None:
        m = body["market_ticker"]
        b = Book()
        b.yes = _levels(body.get("yes_dollars_fp"))
        b.no = _levels(body.get("no_dollars_fp"))
        b.valid = b.known = True
        self.books[m] = b
        ev = self.rows["book_events"]
        ev.append(
            self._base(t, rec, msg, body, "snapshot")
            | {"side": None, "price": None, "delta": None, "size_after": None}
        )
        for side, lv in (("yes", b.yes), ("no", b.no)):
            for p, s in sorted(lv.items()):
                ev.append(
                    self._base(t, rec, msg, body, "level")
                    | {"side": side, "price": p, "delta": s, "size_after": s}
                )
        self._emit_top(t, m, b)

    def _delta(self, t, rec, msg, body) -> None:
        m = body["market_ticker"]
        b = self._book(m)
        side = body["side"]
        p = parse_price(body["price_dollars"])
        d = parse_size(body["delta_fp"])
        levels = b.yes if side == "yes" else b.no
        new = levels.get(p, 0) + d
        broke = new < 0 and b.valid
        if new < 0:
            self.counts["negative_level"] += 1
            b.valid = False  # our book disagrees with the exchange; wait for a snapshot
        if new <= 0:
            levels.pop(p, None)
        else:
            levels[p] = new
        self.rows["book_events"].append(
            self._base(t, rec, msg, body, "delta")
            | {"side": side, "price": p, "delta": d, "size_after": max(new, 0)}
        )
        if broke:
            self._invalid_row(t, m)
        self._emit_top(t, m, b)

    def _ticker(self, t, rec, msg, body) -> None:
        m = body["market_ticker"]
        tb = parse_price(body["yes_bid_dollars"])
        ta = parse_price(body["yes_ask_dollars"])
        self.rows["tickers"].append(
            {
                "recv_ns": t,
                "market": m,
                "last_price": parse_price(body["price_dollars"]),
                "yes_bid": tb,
                "yes_ask": ta,
                "yes_bid_size": parse_size(body.get("yes_bid_size_fp", "0")),
                "yes_ask_size": parse_size(body.get("yes_ask_size_fp", "0")),
                "volume": parse_size(body.get("volume_fp", "0")),
                "open_interest": parse_size(body.get("open_interest_fp", "0")),
                "exch_ts_ms": body.get("ts_ms"),
            }
        )
        b = self.books.get(m)
        if b is None:
            bid = ask = None
            valid = False
        else:
            bid, _, ask, _ = b.top()
            valid = b.valid and b.known
        exact = valid and bid == tb and ask == ta
        rows = self.rows["tob_checks"]
        rows.append(
            {
                "recv_ns": t,
                "market": m,
                "ticker_bid": tb,
                "ticker_ask": ta,
                "book_bid": bid,
                "book_ask": ask,
                "book_valid": valid,
                "match_exact": exact,
                "match_window": exact,
            }
        )
        if valid and not exact:
            self._checks.append((len(rows) - 1, m, t, tb, ta))

    def _trade(self, t, rec, msg, body) -> None:
        tid = body["trade_id"]
        if tid in self._seen_trades:
            self.counts["dup_trades"] += 1
            return
        self._seen_trades.add(tid)
        self.rows["trades"].append(
            {
                "recv_ns": t,
                "trade_id": tid,
                "market": body["market_ticker"],
                "yes_price": parse_price(body["yes_price_dollars"]),
                "no_price": parse_price(body["no_price_dollars"]),
                "count": parse_size(body["count_fp"]),
                "taker_outcome_side": body.get("taker_outcome_side") or body.get("taker_side"),
                "taker_book_side": body.get("taker_book_side"),
                "is_block_trade": bool(body.get("is_block_trade", False)),
                "exch_ts_ms": body.get("ts_ms"),
            }
        )

    def _lifecycle(self, t, rec, msg, body) -> None:
        self.rows["lifecycle"].append(
            {
                "recv_ns": t,
                "market": body.get("market_ticker"),
                "event_type": body.get("event_type"),
                "msg": json.dumps(body, sort_keys=True),
            }
        )

    # -------------------------------------------------------------- finish
    def finish(self) -> dict:
        """Resolve windowed checks and return validation stats."""
        rows = self.rows["tob_checks"]
        for idx, m, t, tb, ta in self._checks:
            times, states = self._history.get(m, ([], []))
            i = max(bisect.bisect_right(times, t - self.window_ns) - 1, 0)
            while i < len(times) and times[i] <= t + self.window_ns:
                bid, ask, valid = states[i]
                if valid and bid == tb and ask == ta:
                    rows[idx]["match_window"] = True
                    break
                i += 1
        valid = [r for r in rows if r["book_valid"]]
        n = len(valid)
        exact = sum(r["match_exact"] for r in valid)
        window = sum(r["match_window"] for r in valid)
        return {
            "tob_checks_total": len(rows),
            "tob_checks_valid": n,
            "tob_checks_excluded_invalid_book": len(rows) - n,
            "tob_match_exact_rate": exact / n if n else None,
            "tob_match_window_rate": window / n if n else None,
            "tob_gate_threshold": GATE_TOB_MATCH,
            "tob_gate_pass": (window / n > GATE_TOB_MATCH) if n else None,
            "counts": dict(self.counts),
            "rows": {k: len(v) for k, v in self.rows.items()},
        }


# ------------------------------------------------------------------ ESPN odds


def curate_espn(records: Iterable[dict]) -> list[dict]:
    out = []
    for r in records:
        if r.get("resource") != "espn_scoreboard" or r.get("status") != 200 or "raw" not in r:
            continue
        try:
            data = json.loads(r["raw"])
        except json.JSONDecodeError:
            continue
        for ev in data.get("events") or []:
            try:
                comp = ev["competitions"][0]
                teams = {c["homeAway"]: c["team"]["abbreviation"] for c in comp["competitors"]}
            except (KeyError, IndexError):
                continue
            for o in comp.get("odds") or []:
                ml = o.get("moneyline") or {}

                def _ml(side, ml=ml):
                    s = ml.get(side) or {}
                    return (s.get("close") or {}).get("odds") or (s.get("open") or {}).get("odds")

                out.append(
                    {
                        "recv_ns": r["recv_ns"],
                        "game_id": str(ev.get("id")),
                        "state": ((ev.get("status") or {}).get("type") or {}).get("state"),
                        "home": teams.get("home"),
                        "away": teams.get("away"),
                        "provider": (o.get("provider") or {}).get("name"),
                        "spread": None if o.get("spread") is None else str(o.get("spread")),
                        "over_under": None if o.get("overUnder") is None else str(o["overUnder"]),
                        "ml_home": _ml("home"),
                        "ml_away": _ml("away"),
                    }
                )
    return out


def _iso_ns(s: str | None) -> int | None:
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    return int(dt.timestamp()) * 1_000_000_000


def _int_or_none(v) -> int | None:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def curate_espn_games(records: Iterable[dict]) -> list[dict]:
    """Game state per ESPN scoreboard poll. Raw records marked ``unchanged`` (no body) repeat
    the previous body, so they add no new state and are skipped."""
    out = []
    for r in records:
        if r.get("resource") != "espn_scoreboard" or r.get("status") != 200 or "raw" not in r:
            continue
        try:
            data = json.loads(r["raw"])
        except json.JSONDecodeError:
            continue
        for ev in data.get("events") or []:
            try:
                comp = ev["competitions"][0]
                side = {c["homeAway"]: c for c in comp["competitors"]}
                home, away = side["home"], side["away"]
            except (KeyError, IndexError):
                continue
            st = ev.get("status") or {}
            typ = st.get("type") or {}
            clock = st.get("clock")
            out.append(
                {
                    "recv_ns": r["recv_ns"],
                    "game_id": str(ev.get("id")),
                    "start_ns": _iso_ns(ev.get("date")),
                    "state": typ.get("state"),
                    "completed": bool(typ.get("completed")),
                    "period": _int_or_none(st.get("period")),
                    "clock_s": None if clock is None else float(clock),
                    "home": home["team"]["abbreviation"],
                    "away": away["team"]["abbreviation"],
                    "home_score": _int_or_none(home.get("score")),
                    "away_score": _int_or_none(away.get("score")),
                }
            )
    return out


def curate_milestones(records: Iterable[dict]) -> list[dict]:
    """Scheduled tip-off per Kalshi game event, from the recorder's ``/milestones`` records."""
    out = []
    for r in records:
        if not str(r.get("resource", "")).startswith("milestone:") or "raw" not in r:
            continue
        try:
            items = json.loads(r["raw"])
        except json.JSONDecodeError:
            continue
        for m in items if isinstance(items, list) else []:
            start = _iso_ns(m.get("start_date"))
            if start is None:
                continue
            status = str((m.get("details") or {}).get("status", ""))
            for et in m.get("related_event_tickers") or []:
                out.append(
                    {
                        "recv_ns": r["recv_ns"],
                        "event_ticker": et,
                        "start_ns": start,
                        "status": status,
                    }
                )
    return out


# ------------------------------------------------------------------ IO


def merged_records(files: list[Path]) -> Iterator[dict]:
    """Merge several time-ordered raw files by recv_ns (file order breaks ties)."""

    def keyed(i: int, p: Path):
        for j, r in enumerate(iter_raw([p])):
            yield (r["recv_ns"], i, j, r)

    for _, _, _, r in heapq.merge(*(keyed(i, p) for i, p in enumerate(files))):
        yield r


def _state_path(cfg: AppConfig, day: str) -> Path:
    return cfg.path("curated") / "kalshi" / "book_state" / f"{day}.json.gz"


def load_seed(cfg: AppConfig, day: str) -> dict[str, Book] | None:
    prev = (date_cls.fromisoformat(day) - timedelta(days=1)).isoformat()
    p = _state_path(cfg, prev)
    if not p.exists():
        return None
    with gzip.open(p, "rt") as f:
        return {m: Book.from_json(b) for m, b in json.load(f).items()}


def _write_parquet(df: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    df.write_parquet(tmp)
    os.replace(tmp, path)


def curate_day(cfg: AppConfig, day: str) -> dict:
    raw = cfg.path("raw")
    out_root = cfg.path("curated") / "kalshi"
    ws_files = sorted((raw / "kalshi_ws" / day).glob("*.jsonl.gz"))
    seed = load_seed(cfg, day)
    cur = Curator(window_ms=cfg.settings.curate.tob_window_ms, seed=seed)
    for rec in merged_records(ws_files):
        cur.process(rec)
    stats = cur.finish()
    odds_files = sorted((raw / "odds" / day).glob("*.jsonl.gz"))
    cur.rows["espn_odds"] = curate_espn(merged_records(odds_files))
    cur.rows["espn_games"] = curate_espn_games(merged_records(odds_files))
    live_files = sorted((raw / "kalshi_live" / day).glob("*.jsonl.gz"))
    cur.rows["milestones"] = curate_milestones(merged_records(live_files))
    for name, schema in TABLES.items():
        _write_parquet(frame(cur.rows[name], schema), out_root / name / f"date={day}.parquet")
    sp = _state_path(cfg, day)
    sp.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(sp, "wt") as f:
        json.dump({m: b.to_json() for m, b in cur.books.items()}, f)
    summary = {
        "date": day,
        "ws_files": len(ws_files),
        "seeded_books": len(seed or {}),
        "config_hash": cfg.config_hash(),
        **stats,
        "rows": {k: len(v) for k, v in cur.rows.items()},
    }
    sdir = out_root / "summary"
    sdir.mkdir(parents=True, exist_ok=True)
    (sdir / f"{day}.json").write_text(json.dumps(summary, indent=1))
    return summary


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/settings.yaml")
    ap.add_argument("--date", required=True)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(curate_day(load_config(args.config), args.date), indent=1))


if __name__ == "__main__":
    main()
