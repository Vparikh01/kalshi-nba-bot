"""Recorder health: heartbeat file, gap counters, disk usage, alerts, daily summary.

* ``HealthMonitor.run`` writes ``data/state/heartbeat.json`` every ``heartbeat_interval_s``
  (atomic replace) and a ``health`` record to raw, checks staleness / disk, and posts alerts to
  ``KNBA_ALERT_WEBHOOK`` (optional; at most once per condition per hour).
* ``daily_summary`` reads one UTC day of raw files and reports messages per channel, gaps,
  reconnects, resyncs, poll results and odds credits.

CLI::

    python -m knba.recorder.health --summary --date 2026-11-27
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import re
import shutil
import time
from collections import Counter, defaultdict
from pathlib import Path

import httpx

from knba.config import AppConfig, load_config
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter, iter_raw

log = logging.getLogger(__name__)
TYPE_RE = re.compile(r'"type"\s*:\s*"([a-z_0-9]+)"')


def disk_free_gb(path: Path) -> float:
    p = path
    while not p.exists():
        p = p.parent
    return shutil.disk_usage(p).free / 1e9


def dir_size_bytes(path: Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) if path.exists() else 0


class HealthMonitor:
    def __init__(
        self,
        cfg: AppConfig,
        stats: Stats,
        writer: RawWriter | None = None,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        extra_checks=None,
        expected_sources: set[str] | None = None,
    ) -> None:
        self.cfg = cfg
        self.hcfg = cfg.settings.health
        self.stats = stats
        self.writer = writer
        self.heartbeat_path = cfg.path("state") / "heartbeat.json"
        self._alerted: dict[str, float] = {}
        self._transport = transport
        self._extra_checks = extra_checks or (lambda: [])
        self.expected_sources = expected_sources
        self._stop = asyncio.Event()

    def stop(self) -> None:
        self._stop.set()

    def problems(self, now_ns: int | None = None) -> list[str]:
        now_ns = now_ns or time.time_ns()
        out = []
        started = self.stats.started_ns
        for source, limit in self.hcfg.stale_after_s.items():
            if self.expected_sources is not None and source not in self.expected_sources:
                continue
            last = self.stats.last_ns.get(source, started)
            age = (now_ns - last) / 1e9
            if age > limit:
                out.append(f"{source} stale for {age:.0f}s (limit {limit:.0f}s)")
        free = disk_free_gb(self.cfg.path("raw"))
        if free < self.hcfg.min_free_disk_gb:
            out.append(f"low disk: {free:.1f} GB free (min {self.hcfg.min_free_disk_gb})")
        if self.stats.flags.get("odds_api.budget_exhausted"):
            out.append("odds api daily credit budget exhausted")
        out.extend(self._extra_checks())
        return out

    def heartbeat(self) -> dict:
        now = time.time_ns()
        hb = {
            "ts_ns": now,
            "pid": os.getpid(),
            "uptime_s": round((now - self.stats.started_ns) / 1e9, 1),
            "disk_free_gb": round(disk_free_gb(self.cfg.path("raw")), 2),
            "problems": self.problems(now),
            **self.stats.snapshot(),
        }
        self.heartbeat_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.heartbeat_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(hb, indent=1, default=str))
        os.replace(tmp, self.heartbeat_path)
        if self.writer is not None:
            self.writer.write({"recv_ns": now, "kind": "heartbeat", "data": hb})
        return hb

    async def alert(self, problems: list[str]) -> list[str]:
        """Post new problems to the webhook (rate limited). Returns the ones sent."""
        url = self.cfg.env.knba_alert_webhook
        now = time.monotonic()
        fresh = [p for p in problems if now - self._alerted.get(p.split(" ")[0], -1e18) > 3600]
        if not fresh:
            return []
        for p in fresh:
            self._alerted[p.split(" ")[0]] = now
            log.warning("health: %s", p)
        if url is None:
            return fresh
        text = "knba recorder: " + "; ".join(fresh)
        try:
            async with httpx.AsyncClient(timeout=10, transport=self._transport) as http:
                await http.post(url.get_secret_value(), json={"text": text, "content": text})
        except httpx.HTTPError as e:
            log.warning("alert webhook failed: %r", e)
        return fresh

    async def run(self) -> None:
        while not self._stop.is_set():
            hb = self.heartbeat()
            if hb["problems"]:
                await self.alert(hb["problems"])
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), self.hcfg.heartbeat_interval_s)


# ---------------------------------------------------------------------------- daily summary


def daily_summary(cfg: AppConfig, date: str) -> dict:
    raw = cfg.path("raw")
    out: dict = {"date": date, "sources": {}}
    for src_dir in sorted(p for p in raw.glob("*") if p.is_dir()):
        files = sorted((src_dir / date).glob("*.jsonl.gz"))
        if not files:
            continue
        s: dict = {"files": len(files), "bytes": sum(f.stat().st_size for f in files), "records": 0}
        types: Counter = Counter()
        events: Counter = Counter()
        gaps: Counter = Counter()
        resources: dict[str, Counter] = defaultdict(Counter)
        conns = set()
        for r in iter_raw(files):
            s["records"] += 1
            kind = r.get("kind")
            if src_dir.name == "kalshi_ws":
                if kind == "event":
                    events[r["event"]] += 1
                    if r["event"] == "gap":
                        gaps[r.get("channel", "?")] += 1
                elif kind is None:
                    conns.add(r.get("conn"))
                    m = TYPE_RE.search(r.get("raw", "")[:200])
                    types[m.group(1) if m else "?"] += 1
            elif "resource" in r:
                res = r["resource"].split(":")[0]
                if kind == "error":
                    resources[res]["error"] += 1
                elif r.get("status") != 200:
                    resources[res][f"http_{r.get('status')}"] += 1
                else:
                    resources[res]["changed" if "raw" in r else "unchanged"] += 1
            elif kind:
                events[kind] += 1
        if types:
            s["messages_by_type"] = dict(types.most_common())
            s["connections"] = len(conns)
        if events:
            s["events"] = dict(events)
        if gaps:
            s["gaps_by_channel"] = dict(gaps)
        if resources:
            s["polls"] = {k: dict(v) for k, v in sorted(resources.items())}
        out["sources"][src_dir.name] = s
    ledger = cfg.path("state") / "odds_ledger.jsonl"
    if ledger.exists():
        credits = 0
        for line in ledger.read_text().splitlines():
            with contextlib.suppress(json.JSONDecodeError):
                e = json.loads(line)
                if e.get("day") == date:
                    credits += int(e.get("cost", 0))
        out["odds_api_credits"] = credits
    out["disk_free_gb"] = round(disk_free_gb(raw), 2)
    out["raw_total_bytes"] = dir_size_bytes(raw)
    return out


def summary_markdown(s: dict) -> str:
    lines = [f"# Recorder daily summary {s['date']}", ""]
    for name, src in s["sources"].items():
        lines.append(
            f"## {name}: {src['records']:,} records, {src['files']} files, "
            f"{src['bytes'] / 1e6:.1f} MB"
        )
        for key in ("messages_by_type", "events", "gaps_by_channel", "polls"):
            if key in src:
                lines.append(f"- {key}: `{json.dumps(src[key])}`")
        if "connections" in src:
            lines.append(f"- connections: {src['connections']}")
        lines.append("")
    if "odds_api_credits" in s:
        lines.append(f"Odds API credits used: {s['odds_api_credits']}")
    lines.append(
        f"Disk free: {s['disk_free_gb']} GB; raw total {s['raw_total_bytes'] / 1e9:.2f} GB"
    )
    return "\n".join(lines) + "\n"


def write_summary(cfg: AppConfig, date: str) -> Path:
    s = daily_summary(cfg, date)
    d = cfg.path("state") / "summaries"
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{date}.json").write_text(json.dumps(s, indent=1))
    md = d / f"{date}.md"
    md.write_text(summary_markdown(s))
    return md


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/settings.yaml")
    ap.add_argument("--summary", action="store_true")
    ap.add_argument("--date", required=True)
    args = ap.parse_args()
    cfg = load_config(args.config)
    if args.summary:
        path = write_summary(cfg, args.date)
        print(path.read_text())


if __name__ == "__main__":
    main()
