"""Shadow broker (PLAN M5, realism track): run strategies on live recorder data, place no orders.

    uv run python -m knba.broker.shadow --config config/shadow.yaml           # run (VM service)
    uv run python -m knba.broker.shadow --config config/shadow.yaml --report  # summarize

Places no orders anywhere: there is no order client in this module, and the only network call
is one public, unauthenticated GET for the series fee type. It reads the recorder's raw and
spool files (never writes them) and writes only under ``shadow.dir``.

How it works:
* ``data/live.py`` follows the recorder's files and converts records with the same curation
  code backtests use; each strategy runs in the same engine (``sim/engine.py``), built by the
  same constructor (``run/backtest.make_backtest``), so fills come from the same queue and
  latency model. The engine runs in event time (receive timestamps), so processing delay on the
  VM does not change results.
* One engine per strategy runs continuously across games. Positions are held to settlement:
  when a market's result arrives (``market_lifecycle_v2``), its position is settled into the
  ledger and the market is dropped from memory.
* Ledger: ``<dir>/<strategy>/ledger.jsonl``, one JSON object per fill, markout or settlement.
  Markouts use the mid at ``t + h`` (the last mid at or before it, exactly as
  ``sim/markouts.py``).
* Checkpoint: every ``checkpoint_every_s`` and on SIGTERM the whole state is pickled
  atomically, with the ledger sizes. A restart truncates each ledger to its checkpointed size
  and resumes from the last released record, so nothing is counted twice.

First start: books are unknown until a snapshot. The recorder sends snapshots only when it
subscribes, so the first start should be seeded with a curated end-of-day book state
(``seed_books``, from ``make curate`` of the day before ``start_hour``). Tip-off times recorded
before ``start_hour`` are read from raw ``kalshi_live`` files.
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import logging
import os
import pickle
import signal
import sys
import time
from collections import deque
from datetime import UTC, datetime
from pathlib import Path

from knba.config import AppConfig, load_config, load_yaml
from knba.data.curate import Book, merged_records
from knba.data.episodes import game_key
from knba.data.live import SOURCES, LiveConverter, Merger, ShadowMeta, SourceFollower
from knba.money import ONE_DOLLAR
from knba.run.backtest import git_sha, make_backtest
from knba.sim.engine import Backtest, MarketRow
from knba.sim.fees import FeeSchedule

log = logging.getLogger("knba.shadow")
S = 1_000_000_000
MICRO_PER_UNIT_DOLLAR = 10_000
HORIZONS_S = (60, 300)
CHECKPOINT_VERSION = 1


def _rss_mb() -> float | None:
    try:  # Linux: current resident set from /proc
        pages = int(Path("/proc/self/statm").read_text().split()[1])
        return round(pages * os.sysconf("SC_PAGE_SIZE") / 2**20, 1)
    except (OSError, ValueError, IndexError):
        return None


def _hour_ns(key: str) -> int:
    return int(datetime.strptime(key, "%Y%m%dT%H").replace(tzinfo=UTC).timestamp()) * S


class ResumeError(RuntimeError):
    pass


class StrategyShadow:
    """One strategy's engine plus its ledger bookkeeping."""

    def __init__(self, name: str, scfg: dict, fees: FeeSchedule, meta: ShadowMeta) -> None:
        self.name = name
        self.scfg = scfg
        self.bt: Backtest = make_backtest(scfg, fees, meta, "shadow")
        self.pending: dict[int, deque] = {h: deque() for h in HORIZONS_S}
        self.n_fills = 0
        self.settled_net_micro = 0
        self.settled_markets = 0

    # ledger lines are returned, the app writes them
    def before(self, t: int) -> list[dict]:
        """Markouts due strictly before ``t``: the exchange state now is the state at the due
        time, because no input row lies between."""
        out = []
        ex = self.bt.ex
        for h, q in self.pending.items():
            while q and q[0][0] < t:
                _, f = q.popleft()
                mid = ex.last_mid(f["market"])
                mo = None
                if mid is not None:
                    mo = mid - f["price"] if f["side"] == "yes" else (ONE_DOLLAR - mid) - f["price"]
                out.append({"type": "markout", "fill": f["fill"], "h_s": h, "mo": mo})
        return out

    def after(self) -> list[dict]:
        out = []
        ex = self.bt.ex
        for f in ex.fills:
            self.n_fills += 1
            row = {"type": "fill", "fill": self.n_fills} | f
            out.append(row)
            for h in HORIZONS_S:
                self.pending[h].append((f["t"] + h * S, row))
        ex.fills.clear()
        self.bt.inventory.clear()
        return out

    def settle(self, t: int, market: str, result: str) -> list[dict]:
        bt, ex = self.bt, self.bt.ex
        out = []
        pos = ex.positions.get(market)
        if pos is not None and (pos.yes or pos.no):
            value = (pos.yes if result == "yes" else pos.no) * MICRO_PER_UNIT_DOLLAR
            net = value - pos.cost_micro - pos.fees_micro
            out.append(
                {
                    "type": "settle",
                    "t": t,
                    "market": market,
                    "game": game_key(market),
                    "result": result,
                    "yes": pos.yes,
                    "no": pos.no,
                    "cost_micro": pos.cost_micro,
                    "fees_micro": pos.fees_micro,
                    "net_micro": net,
                }
            )
            self.settled_net_micro += net
            self.settled_markets += 1
        # the market is closed: drop it everywhere
        ex.positions.pop(market, None)
        bt.local.positions.pop(market, None)
        for oid in [o for o, so in ex.orders.items() if so.place.market == market]:
            ex.orders.pop(oid, None)
        for oid in [o for o, lo in bt.local.orders.items() if lo.place.market == market]:
            bt.local.orders.pop(oid, None)
        for k in [k for k in ex.flows if k[0] == market]:
            ex.flows.pop(k, None)
        ex.books.pop(market, None)
        ex.mids.pop(market, None)
        bt.view.books.pop(market, None)
        return out

    def prune(self) -> None:
        for m, (ts, vs) in self.bt.ex.mids.items():
            if len(ts) > 1:
                self.bt.ex.mids[m] = (ts[-1:], vs[-1:])
        del self.bt.equity[:-100]

    def status(self) -> dict:
        bt = self.bt
        pos = {
            m: {"yes": p.yes / 100, "no": p.no / 100}
            for m, p in bt.ex.positions.items()
            if p.yes or p.no
        }
        return {
            "open_orders": len(bt.ex.orders),
            "positions": pos,
            "fills": self.n_fills,
            "settled_markets": self.settled_markets,
            "settled_net_usd": self.settled_net_micro / 1e6,
            "rejects": dict(bt.rejects),
        }


class Shadow:
    def __init__(self, cfg: AppConfig, conf: dict) -> None:
        self.cfg = cfg
        self.conf = conf
        self.dir = (
            cfg.root / conf["dir"] if not Path(conf["dir"]).is_absolute() else Path(conf["dir"])
        )
        self.dir.mkdir(parents=True, exist_ok=True)
        self.ckpt = self.dir / "checkpoint.pkl"
        self.stop = False
        self._ledgers: dict[str, object] = {}
        self.rows = 0
        self.started_wall = time.time()

    # ------------------------------------------------------------------ setup
    def fee_types(self, series: list[str]) -> dict[str, tuple[str, str]]:
        cache = self.dir / "series.json"
        known = json.loads(cache.read_text()) if cache.exists() else {}
        missing = [s for s in series if s not in known]
        if missing:
            from knba.clients.kalshi import KalshiRest

            async def fetch() -> dict:
                out = {}
                async with KalshiRest(
                    self.cfg.settings.kalshi.prod_rest, signer=None, max_rps=2
                ) as rest:  # public endpoint, no key
                    for s in missing:
                        d = await rest.series_one(s)
                        out[s] = [d["fee_type"], str(d.get("fee_multiplier", 1))]
                return out

            known |= asyncio.run(fetch())
            cache.write_text(json.dumps(known, indent=1))
        return {s: (v[0], v[1]) for s, v in known.items()}

    def fresh(self) -> dict:
        conf = self.conf
        start_key = conf["start_hour"]
        start_ns = _hour_ns(start_key)
        scfgs = [load_yaml(self.cfg.root / p) for p in conf["strategies"]]
        series = sorted({s for sc in scfgs for s in sc["series"]})
        fees = FeeSchedule.load(self.cfg.root / "config" / "fees.yaml")
        seed = None
        if conf.get("seed_books"):
            p = self.cfg.root / conf["seed_books"]
            with gzip.open(p, "rt") as f:
                seed = {m: Book.from_json(b) for m, b in json.load(f).items()}
            log.info("seeded %d books from %s", len(seed), p.name)
        conv = LiveConverter(tuple(series), seed=seed)
        raw_live = sorted((self.cfg.path("raw") / "kalshi_live").glob("*/*.jsonl.gz"))
        for rec in merged_records(raw_live):
            if rec["recv_ns"] < start_ns:
                conv.milestone(rec)
        log.info("tip-off known for %d games before the start", len(conv.tips))
        meta = ShadowMeta(self.fee_types(series), conv.tips)
        runners = [StrategyShadow(sc["strategy"], sc, fees, meta) for sc in scfgs]
        followers = [
            SourceFollower(s, self.cfg.path("raw"), self.cfg.path("spool"), start_key)
            for s in SOURCES
        ]
        merger = Merger(followers, lag_ns=int(conf.get("lag_s", 10)) * S)
        for r in runners:
            (self.dir / r.name).mkdir(exist_ok=True)
            (self.dir / r.name / "ledger.jsonl").write_text("")
        return {
            "version": CHECKPOINT_VERSION,
            "git_sha": git_sha(self.cfg.root),
            "conf": conf,
            "merger": merger,
            "conv": conv,
            "meta": meta,
            "runners": runners,
            "ledger_sizes": {r.name: 0 for r in runners},
            "rows": 0,
            "hour": start_key,
        }

    def load(self) -> dict:
        try:
            with open(self.ckpt, "rb") as f:
                st = pickle.load(f)
        except (pickle.UnpicklingError, AttributeError, ModuleNotFoundError, EOFError) as e:
            raise ResumeError(str(e)) from e
        if st.get("version") != CHECKPOINT_VERSION:
            raise ResumeError("checkpoint version changed")
        sha = git_sha(self.cfg.root)
        if st["git_sha"] != sha:
            log.warning("checkpoint from %s, code at %s", st["git_sha"][:8], sha[:8])
        for name, size in st["ledger_sizes"].items():
            p = self.dir / name / "ledger.jsonl"
            if p.exists() and p.stat().st_size > size:
                with open(p, "r+b") as f:
                    f.truncate(size)  # drop lines written after the checkpoint
        st["merger"].resume_positions()
        return st

    # ------------------------------------------------------------------ io
    def _ledger(self, name: str):
        f = self._ledgers.get(name)
        if f is None:
            f = self._ledgers[name] = open(self.dir / name / "ledger.jsonl", "a")  # noqa: SIM115
        return f

    def _write(self, name: str, lines: list[dict]) -> None:
        if lines:
            f = self._ledger(name)
            for x in lines:
                f.write(json.dumps(x, default=str) + "\n")

    def save(self, st: dict) -> None:
        for f in self._ledgers.values():
            f.flush()
            os.fsync(f.fileno())
        st["ledger_sizes"] = {
            r.name: (self.dir / r.name / "ledger.jsonl").stat().st_size for r in st["runners"]
        }
        st["rows"] = self.rows
        tmp = self.ckpt.with_suffix(".tmp")
        with open(tmp, "wb") as f:
            pickle.dump(st, f, protocol=pickle.HIGHEST_PROTOCOL)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.ckpt)

    def write_status(self, st: dict) -> None:
        m: Merger = st["merger"]
        now = time.time_ns()
        s = {
            "wall_utc": datetime.now(UTC).isoformat(timespec="seconds"),
            "data_utc": datetime.fromtimestamp(m.last_t / S, UTC).isoformat(timespec="seconds")
            if m.last_t
            else None,
            "lag_s": round((now - m.last_t) / S, 1) if m.last_t else None,
            "rows": self.rows,
            "late_records": m.late,
            "tips_known": len(st["conv"].tips),
            "positions": {f.source: [f.cur[1] if f.cur else None, f.consumed] for f in m.followers},
            "strategies": {r.name: r.status() for r in st["runners"]},
            "rss_mb": _rss_mb(),
            "places_orders": False,
        }
        tmp = self.dir / "status.json.tmp"
        tmp.write_text(json.dumps(s, indent=1))
        os.replace(tmp, self.dir / "status.json")

    # ------------------------------------------------------------------ loop
    def process(self, st: dict, source: str, rec: dict) -> None:
        rows, results = st["conv"].convert(source, rec)
        for row in rows:
            self.step(st, row)
        for t, market, res in results:
            for r in st["runners"]:
                self._write(r.name, r.settle(t, market, res))
            st["meta"].forget(market)

    def step(self, st: dict, row: MarketRow) -> None:
        for r in st["runners"]:
            self._write(r.name, r.before(row.t))
            r.bt.step(row)
            self._write(r.name, r.after())
        self.rows += 1

    def run(self, *, reset: bool = False, until_ns: int | None = None, now_fn=time.time_ns) -> dict:
        if reset or not self.ckpt.exists():
            st = self.fresh()
            self.save(st)
        else:
            st = self.load()
        self.rows = st["rows"]
        conf = self.conf
        poll_s = float(conf.get("poll_s", 2))
        every_ck = float(conf.get("checkpoint_every_s", 300))
        every_st = float(conf.get("status_every_s", 30))
        last_ck = last_st = time.monotonic()
        merger: Merger = st["merger"]
        while not self.stop:
            batch = merger.poll(now_fn())
            for source, key, idx, rec in batch:
                if until_ns is not None and rec["recv_ns"] >= until_ns:
                    self.stop = True
                    break
                self.process(st, source, merger.commit(source, key, idx, rec))
            hour = (
                datetime.fromtimestamp(merger.last_t / S, UTC).strftime("%Y%m%dT%H")
                if merger.last_t
                else st["hour"]
            )
            if hour != st["hour"]:
                st["hour"] = hour
                st["conv"].prune()
                for r in st["runners"]:
                    r.prune()
            mono = time.monotonic()
            if mono - last_st >= every_st:
                self.write_status(st)
                last_st = mono
            if mono - last_ck >= every_ck:
                self.save(st)
                last_ck = mono
            if not batch and not self.stop:
                if until_ns is not None:
                    break  # replay mode: no more data
                time.sleep(poll_s)
        self.save(st)
        self.write_status(st)
        for f in self._ledgers.values():
            f.close()
        return st


# ---------------------------------------------------------------------- report


def report(dir_: Path) -> dict:
    out = {}
    for led in sorted(dir_.glob("*/ledger.jsonl")):
        fills, mos, settles = {}, {}, []
        for line in led.read_text().splitlines():
            x = json.loads(line)
            if x["type"] == "fill":
                fills[x["fill"]] = x
            elif x["type"] == "markout":
                mos[(x["fill"], x["h_s"])] = x["mo"]
            elif x["type"] == "settle":
                settles.append(x)
        games: dict[str, dict] = {}
        for f in fills.values():
            g = games.setdefault(f["game"], {"fills": 0, "contracts": 0.0, "fees_usd": 0.0})
            g["fills"] += 1
            g["contracts"] += f["count"] / 100
            g["fees_usd"] += f["fee_micro"] / 1e6
        for s in settles:
            g = games.setdefault(s["game"], {"fills": 0, "contracts": 0.0, "fees_usd": 0.0})
            g["net_usd"] = g.get("net_usd", 0.0) + s["net_micro"] / 1e6
        mo60 = [
            (mos[(k, 60)], f["count"]) for k, f in fills.items() if mos.get((k, 60)) is not None
        ]
        settled = [g for g in games.values() if "net_usd" in g]
        out[led.parent.name] = {
            "games_filled": len(games),
            "games_settled": len(settled),
            "contracts": sum(g["contracts"] for g in games.values()),
            "fees_usd": sum(g["fees_usd"] for g in games.values()),
            "net_settled_usd": sum(g["net_usd"] for g in settled),
            "mean_60s_markout_c": (
                sum(m * c for m, c in mo60) / sum(c for _, c in mo60) / 100 if mo60 else None
            ),
            "per_game": games,
        }
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/shadow.yaml")
    ap.add_argument("--settings", default="config/settings.yaml")
    ap.add_argument("--reset", action="store_true", help="discard the checkpoint and ledgers")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--log-level", default="INFO")
    a = ap.parse_args()
    logging.basicConfig(level=a.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = load_config(a.settings)
    conf = load_yaml(cfg.root / a.config)
    sh = Shadow(cfg, conf)
    if a.report:
        print(json.dumps(report(sh.dir), indent=1))
        return

    def _stop(*_):
        sh.stop = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    try:
        sh.run(reset=a.reset)
    except ResumeError as e:
        log.error("cannot resume from the checkpoint (%s); rerun with --reset", e)
        sys.exit(5)


if __name__ == "__main__":
    main()
