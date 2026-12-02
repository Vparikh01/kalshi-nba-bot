"""Live input for the shadow broker: follow the recorder's files and turn them into engine rows.

The recorder writes the current hour of each source to ``spool/<source>/<name>.jsonl.gz`` with a
gzip sync-flush every couple of seconds, then publishes the closed file into
``raw/<source>/<day>/<name>`` (same name, hard link). This module only reads those files.

* ``GzTail`` decompresses a growing gzip file incrementally, so a busy hour is not
  re-decompressed on every poll.
* ``SourceFollower`` walks one source's files in hour order and remembers its position as
  (file key, records consumed), which is all a checkpoint needs to resume.
* ``Merger`` interleaves the sources by ``recv_ns``. A source with a backlog holds the others
  back to its last read record; a caught-up source holds them back by ``lag_s`` (the
  recorder's flush interval plus margin), so nothing is released out of order in practice.
  A record that still arrives late is counted.
* ``LiveConverter`` turns records into ``MarketRow``s with the same code curation uses
  (``Curator`` for books and trades, ``curate_espn_games`` for game state,
  ``curate_milestones`` for tip-off), so the shadow engine sees what a backtest would see.
"""

from __future__ import annotations

import heapq
import json
import logging
import zlib
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path

from knba.data.curate import Book, Curator, curate_espn_games, curate_milestones
from knba.data.episodes import espn_game_key, game_key, kalshi_team, series_of
from knba.sim.engine import MarketRow
from knba.strategy.base import MarketMeta, SideEvent

log = logging.getLogger(__name__)
SOURCES = ("kalshi_ws", "odds", "kalshi_live")  # rank breaks recv_ns ties: books first
CHUNK = 64 << 10  # compressed bytes per read: ~1 MB of JSON, keeps peaks small


def file_key(name: str) -> tuple[str, str]:
    """``kalshi_ws-20261202T08-instanceX.jsonl.gz`` -> (``20261202T08``, name)."""
    parts = name.split("-")
    return (parts[1] if len(parts) > 2 else "", name)


class GzTail:
    """Incremental reader of a (possibly still growing) .jsonl.gz or .jsonl file."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.gz = path.name.endswith(".gz")
        self._f = open(path, "rb")  # noqa: SIM115 - kept open while the file grows
        self._d = zlib.decompressobj(wbits=31) if self.gz else None
        self._buf = b""
        self._lines: deque[bytes] = deque()
        self.eof = False  # gzip trailer seen: the writer closed the file

    def lines(self, limit: int) -> list[bytes]:
        """Up to ``limit`` complete lines. Each decompressed chunk is split once (linear time);
        a trailing partial line waits for the next chunk."""
        out: list[bytes] = []
        while len(out) < limit:
            q = self._lines
            if q:
                n = min(limit - len(out), len(q))
                out.extend(q.popleft() for _ in range(n))
                continue
            if self.eof:
                break
            raw = self._f.read(CHUNK)
            if not raw:
                break
            if self._d is None:
                data = raw
            else:
                try:
                    data = self._d.decompress(raw)
                except zlib.error as e:
                    log.warning("%s: %s; skipping the rest of the file", self.path.name, e)
                    self.eof = True
                    break
                if self._d.eof:
                    self.eof = True
            parts = (self._buf + data).split(b"\n")
            self._buf = parts.pop()
            q.extend(p + b"\n" for p in parts)
        return out

    def close(self) -> None:
        self._f.close()


@dataclass
class SourceFollower:
    source: str
    raw_root: Path
    spool_root: Path
    start_key: str  # first hour to read, e.g. "20261202T00"
    cur: tuple[str, str] | None = None  # file key being read
    consumed: int = 0  # records of ``cur`` already read
    _tail: GzTail | None = field(default=None, repr=False)

    def __getstate__(self) -> dict:
        d = dict(self.__dict__)
        d["_tail"] = None
        return d

    def _files(self) -> dict[tuple[str, str], Path]:
        out: dict[tuple[str, str], Path] = {}
        for p in (self.spool_root / self.source).glob("*.jsonl*"):
            if p.name.endswith((".jsonl", ".jsonl.gz")):
                out[file_key(p.name)] = p
        day0 = f"{self.start_key[0:4]}-{self.start_key[4:6]}-{self.start_key[6:8]}"
        for d in (self.raw_root / self.source).glob("*"):
            if d.name < day0:
                continue
            for p in d.glob("*.jsonl*"):
                out[file_key(p.name)] = p  # raw wins: the file is final
        return {k: v for k, v in out.items() if k[0] >= self.start_key}

    def _in_raw(self, key: tuple[str, str]) -> bool:
        h = key[0]
        return (self.raw_root / self.source / f"{h[0:4]}-{h[4:6]}-{h[6:8]}" / key[1]).exists()

    def _open(self, key: tuple[str, str], path: Path, skip: int) -> None:
        self._tail = GzTail(path)
        self.cur = key
        n = 0
        while n < skip:
            got = self._tail.lines(min(skip - n, 100_000))
            if not got:
                break
            n += len(got)
        if n < skip:
            log.warning("%s: resume wanted %d records, file has %d", key[1], skip, n)
        self.consumed = n

    def read(
        self, limit: int, max_bytes: int = 4 << 20
    ) -> tuple[list[tuple[tuple[str, str], int, dict]], bool]:
        """Up to ``limit`` new records (and about ``max_bytes`` of JSON: an ESPN scoreboard
        record is ~100 KB) as (file key, index, record), and whether more are already
        available."""
        out: list[tuple[tuple[str, str], int, dict]] = []
        size = 0
        files = None
        while len(out) < limit and size < max_bytes:
            if self._tail is None:
                files = files or self._files()
                keys = sorted(k for k in files if self.cur is None or k >= self.cur)
                if not keys:
                    return out, False
                k = keys[0]
                self._open(k, files[k], self.consumed if k == self.cur else 0)
            assert self._tail is not None and self.cur is not None
            got = []
            while len(got) < limit - len(out) and size < max_bytes:
                part = self._tail.lines(min(256, limit - len(out) - len(got)))
                if not part:
                    break
                got += part
                size += sum(len(x) for x in part)
            for line in got:
                if not line.endswith(b"\n"):
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    log.warning("%s: bad JSON line skipped", self.cur[1])
                    self.consumed += 1
                    continue
                out.append((self.cur, self.consumed, rec))
                self.consumed += 1
            if len(out) >= limit or size >= max_bytes:
                return out, True
            # nothing more in this file right now: is it finished?
            files = self._files()
            newer = [k for k in files if k > self.cur]
            if self._tail.eof or (newer and self._in_raw(self.cur)):
                self._tail.close()
                self._tail = None
                if not newer:
                    self.cur = (self.cur[0], self.cur[1] + "\x00")  # past it; wait for the next
                    self.consumed = 0
                    return out, False
                self.cur, self.consumed = min(newer), 0
                continue
            return out, False
        return out, True


@dataclass
class Merger:
    followers: list[SourceFollower]
    lag_ns: int
    batch: int = 2_000  # records per source per poll; bounds memory (snapshots are large)
    _buf: list[deque] = field(default_factory=list)
    _more: list[bool] = field(default_factory=list)
    released: dict[str, tuple[tuple[str, str], int]] = field(default_factory=dict)
    last_t: int = 0
    late: int = 0

    def __post_init__(self) -> None:
        self._buf = [deque() for _ in self.followers]
        self._more = [True for _ in self.followers]

    def __getstate__(self) -> dict:
        d = dict(self.__dict__)
        d["_buf"] = None  # buffered records are re-read from the resume position
        return d

    def __setstate__(self, d: dict) -> None:
        self.__dict__.update(d)
        self._buf = [deque() for _ in self.followers]
        self._more = [True for _ in self.followers]

    def resume_positions(self) -> None:
        """Point every follower at the record after the last one released."""
        for f in self.followers:
            pos = self.released.get(f.source)
            if pos is not None:
                f.cur, f.consumed = pos[0], pos[1] + 1
            f._tail = None

    def poll(self, now_ns: int) -> list[tuple[str, tuple[str, str], int, dict]]:
        """Records safe to release now, in (recv_ns, source rank) order, as (source, file key,
        index, record). Pass each to ``commit`` when it is processed: only committed records
        count as released, so a checkpoint never skips one."""
        for i, f in enumerate(self.followers):
            if len(self._buf[i]) < self.batch:
                got, more = f.read(self.batch)
                self._buf[i].extend(got)
                self._more[i] = more
        bound = now_ns - self.lag_ns
        for i, b in enumerate(self._buf):
            if self._more[i] and b:
                bound = min(bound, b[-1][2]["recv_ns"])
        heads = []
        for i, b in enumerate(self._buf):
            heads.append(self._take(i, b, bound))
        return [
            (self.followers[rank].source, key, idx, rec)
            for rank, (key, idx, rec) in heapq.merge(
                *heads, key=lambda x: (x[1][2]["recv_ns"], x[0], x[1][1])
            )
        ]

    def commit(self, source: str, key: tuple[str, str], idx: int, rec: dict) -> dict:
        """Mark a record released; a record older than the last one is moved up to it."""
        if rec["recv_ns"] < self.last_t:
            self.late += 1
            rec = dict(rec, recv_ns=self.last_t)
        self.last_t = rec["recv_ns"]
        self.released[source] = (key, idx)
        return rec

    @staticmethod
    def _take(rank: int, b: deque, bound: int) -> list:
        out = []
        while b and b[0][2]["recv_ns"] <= bound:
            out.append((rank, b.popleft()))
        return out


class TwoGenSet:
    """A set that forgets entries older than two ``rotate`` calls: bounded memory for
    duplicate detection, where duplicates arrive seconds apart."""

    def __init__(self) -> None:
        self.new: set = set()
        self.old: set = set()

    def __contains__(self, k) -> bool:
        return k in self.new or k in self.old

    def add(self, k) -> None:
        self.new.add(k)

    def rotate(self) -> None:
        self.old, self.new = self.new, set()

    def __len__(self) -> int:
        return len(self.new) + len(self.old)


class FrameHighWater:
    """Duplicate-frame detection in constant memory: the recorder numbers frames ``n``
    increasingly per connection, so a frame at or below a connection's highest ``n`` was seen.
    Stands in for ``Curator``'s set of every (conn, n), which grows by millions an hour."""

    def __init__(self) -> None:
        self.high: dict[str, int] = {}

    def __contains__(self, k: tuple[str, int]) -> bool:
        return k[1] <= self.high.get(k[0], -1)

    def add(self, k: tuple[str, int]) -> None:
        if k[1] > self.high.get(k[0], -1):
            self.high[k[0]] = k[1]

    def rotate(self) -> None:
        pass

    def __len__(self) -> int:
        return len(self.high)


class LiveCurator(Curator):
    """``Curator`` without the validation bookkeeping, which grows without bound live."""

    def __init__(self, *, seed: dict[str, Book] | None = None) -> None:
        super().__init__(seed=seed)
        self._seen_frames = FrameHighWater()  # type: ignore[assignment]
        self._seen_trades = TwoGenSet()  # type: ignore[assignment]

    def _emit_top(self, t: int, market: str, b: Book) -> None:
        pass  # top_of_book rows and the window-check history are validation only

    def _ticker(self, t, rec, msg, body) -> None:
        pass  # ticker-vs-book checks are validation only

    def prune(self) -> None:
        self._seen_frames.rotate()
        self._seen_trades.rotate()


@dataclass
class LiveConverter:
    series: tuple[str, ...]
    seed: dict[str, Book] | None = None
    tips: dict[str, int] = field(default_factory=dict)  # game -> first recorded tip-off
    results: dict[str, str] = field(default_factory=dict)  # market -> yes/no
    _cur: LiveCurator = field(init=False)
    _last_game: dict[str, dict] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self._cur = LiveCurator(seed=self.seed)
        self.seed = None

    def _mine(self, market: str | None) -> bool:
        return (
            bool(market)
            and "-" in market
            and series_of(market) in self.series
            and market not in self.results  # settled: later rows are of no use
        )

    def milestone(self, rec: dict) -> None:
        for m in curate_milestones([rec]):
            et = m["event_ticker"]
            if "-" in et and et.split("-")[0] in self.series:
                self.tips.setdefault(et.split("-", 1)[1], m["start_ns"])

    def convert(self, source: str, rec: dict) -> tuple[list[MarketRow], list[tuple[int, str, str]]]:
        """Rows for the engine, and (t, market, result) for markets whose result arrived."""
        rows: list[MarketRow] = []
        results: list[tuple[int, str, str]] = []
        if source == "kalshi_ws":
            c = self._cur
            c.process(rec)
            for r in c.rows["book_events"]:
                if self._mine(r["market"]):
                    rows.append(MarketRow(r["recv_ns"], "book", r))
            for r in c.rows["trades"]:
                if self._mine(r["market"]):
                    rows.append(MarketRow(r["recv_ns"], "trade", r))
            for r in c.rows["lifecycle"]:
                if not self._mine(r["market"]):
                    continue
                try:
                    res = json.loads(r["msg"] or "{}").get("result")
                except json.JSONDecodeError:
                    continue
                if res in ("yes", "no"):
                    self.results[r["market"]] = res
                    results.append((r["recv_ns"], r["market"], res))
                    c.books.pop(r["market"], None)
            for v in c.rows.values():
                v.clear()
        elif source == "odds":
            for g in curate_espn_games([rec]):
                if g["start_ns"] is None:
                    continue
                game = espn_game_key(g["start_ns"], g["away"], g["home"])
                payload = {
                    "state": g["state"],
                    "completed": g["completed"],
                    "period": g["period"],
                    "clock_s": g["clock_s"],
                    "home": g["home_score"],
                    "away": g["away_score"],
                    "home_team": kalshi_team(g["home"]),
                    "away_team": kalshi_team(g["away"]),
                }
                if self._last_game.get(game) != payload:
                    self._last_game[game] = payload
                    rows.append(
                        MarketRow(
                            g["recv_ns"], "side", SideEvent(g["recv_ns"], "game", game, payload)
                        )
                    )
        elif source == "kalshi_live":
            self.milestone(rec)
        return rows, results

    def forget_game(self, game: str) -> None:
        self._last_game.pop(game, None)
        for m in [m for m in self._cur.books if "-" in m and game_key(m) == game]:
            self._cur.books.pop(m, None)

    def prune(self) -> None:
        self._cur.prune()


@dataclass
class ShadowMeta:
    """Picklable ``meta`` for the live engine. The tip-off is read on every call because it
    can be recorded after a market's first book row."""

    fee_types: dict[str, tuple[str, str]]
    tips: dict[str, int]
    _cache: dict = field(default_factory=dict)

    def __call__(self, market: str) -> MarketMeta:
        g = game_key(market)
        tip = self.tips.get(g)
        v = self._cache.get(market)
        if v is None or v.tip_ns != tip:
            s = series_of(market)
            if s not in self.fee_types:
                raise KeyError(f"no fee_type for series {s}")
            ft, mult = self.fee_types[s]
            v = self._cache[market] = MarketMeta(market, s, g, ft, mult, tip_ns=tip)
        return v

    def forget(self, market: str) -> None:
        self._cache.pop(market, None)
