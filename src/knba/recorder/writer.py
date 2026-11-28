"""Append-only raw JSONL writer.

* The current hour's file lives in ``spool/<source>/`` as ``.jsonl.gz`` and is compressed as it
  is written: every periodic sync ends a gzip block (``Z_SYNC_FLUSH``) and fsyncs, so everything
  up to the last sync is readable even after a crash, and the spool never holds an hour of
  uncompressed data (a game hour of order books is ~1.5 GB uncompressed, ~150 MB compressed).
* When a record for a new UTC hour arrives (or on close), the gzip stream is closed and the file
  is published into ``raw/<source>/<YYYY-MM-DD>/`` with ``os.link`` (fails if the target exists,
  so raw files are never overwritten), then made read-only. No recompression.
* Raw files are never opened for writing again. Leftover spool files from a crash are finalized
  by ``finalize_spool`` at startup: a ``.jsonl.gz`` without its gzip trailer is published as is
  (``iter_raw`` reads it up to the last complete block); a legacy ``.jsonl`` is compressed.

Each line is one JSON object; every record carries ``recv_ns`` (local receive time, ns since epoch).
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import shutil
import socket
import stat
import time
import uuid
import zlib
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import IO

log = logging.getLogger(__name__)


def hour_key(ns: int) -> str:
    return datetime.fromtimestamp(ns / 1e9, tz=UTC).strftime("%Y%m%dT%H")


def _day_from_hour(hk: str) -> str:
    return f"{hk[0:4]}-{hk[4:6]}-{hk[6:8]}"


def _hour_of(name: str) -> str:
    return name.split("-")[1] if "-" in name else hour_key(time.time_ns())


def publish_raw(spool_file: Path, raw_root: Path) -> Path:
    """Publish a closed spool file into raw/ (no clobber), read-only, and drop the spool copy.

    ``.jsonl.gz`` spool files are linked as they are; legacy ``.jsonl`` files are compressed.
    """
    source = spool_file.parent.name
    dest_dir = raw_root / source / _day_from_hour(_hour_of(spool_file.name))
    dest_dir.mkdir(parents=True, exist_ok=True)
    if spool_file.suffix == ".gz":
        dest = dest_dir / spool_file.name
        os.link(spool_file, dest)  # raises FileExistsError rather than overwrite
        os.chmod(dest, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
        _fsync_dir(dest_dir)
        spool_file.unlink()
        return dest
    dest = dest_dir / (spool_file.name + ".gz")
    tmp = spool_file.with_suffix(spool_file.suffix + ".gz.tmp")
    with open(spool_file, "rb") as src, open(tmp, "wb") as raw_out:
        with gzip.GzipFile(fileobj=raw_out, mode="wb", compresslevel=6, mtime=0) as gz:
            shutil.copyfileobj(src, gz, length=1 << 20)
        raw_out.flush()
        os.fsync(raw_out.fileno())
    os.link(tmp, dest)  # raises FileExistsError rather than overwrite
    os.chmod(dest, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)
    _fsync_dir(dest_dir)
    tmp.unlink()
    spool_file.unlink()
    return dest


def _fsync_dir(d: Path) -> None:
    try:
        fd = os.open(d, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def finalize_spool(spool_root: Path, raw_root: Path, *, exclude: set[Path] | None = None) -> list:
    """Publish leftover spool files (from a crash or restart). Returns published raw paths."""
    out = []
    exclude = exclude or set()
    if not spool_root.exists():
        return out
    for tmp in spool_root.glob("*/*.gz.tmp"):
        tmp.unlink()  # incomplete compression; the .jsonl source is still there
    files = sorted([*spool_root.glob("*/*.jsonl"), *spool_root.glob("*/*.jsonl.gz")])
    for f in files:
        if f in exclude:
            continue
        if f.stat().st_size == 0:
            f.unlink()
            continue
        out.append(publish_raw(f, raw_root))
        log.info("finalized leftover spool file %s", f.name)
    return out


class RawWriter:
    def __init__(
        self,
        source: str,
        raw_root: Path,
        spool_root: Path,
        *,
        fsync_interval_s: float = 2.0,
        instance: str | None = None,
    ) -> None:
        if not source.replace("_", "").isalnum():
            raise ValueError(f"bad source name {source!r}")
        self.source = source
        self.raw_root = raw_root
        self.spool_dir = spool_root / source
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        self.fsync_interval_s = fsync_interval_s
        host = socket.gethostname().split(".")[0].replace("-", "")
        self.instance = instance or f"{host}{os.getpid()}{uuid.uuid4().hex[:6]}"
        self._fh: IO[bytes] | None = None
        self._gz: gzip.GzipFile | None = None
        self._path: Path | None = None
        self._hour: str | None = None
        self._last_sync = 0.0
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"pub-{source}")
        self._pending: list[Future] = []
        self.records_written = 0
        self.published: list[Path] = []

    @property
    def current_path(self) -> Path | None:
        return self._path

    def write(self, record: dict) -> None:
        recv_ns = record.get("recv_ns")
        if not isinstance(recv_ns, int):
            raise ValueError("record needs integer recv_ns")
        hk = hour_key(recv_ns)
        if hk != self._hour:
            self._roll(hk)
        assert self._gz is not None
        line = json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n"
        self._gz.write(line.encode())
        self.records_written += 1
        now = time.monotonic()
        if now - self._last_sync >= self.fsync_interval_s:
            self.sync()

    def sync(self) -> None:
        if self._gz is not None and self._fh is not None:
            self._gz.flush(zlib.Z_SYNC_FLUSH)  # end a deflate block: readable up to here
            self._fh.flush()
            os.fsync(self._fh.fileno())
        self._last_sync = time.monotonic()

    def maybe_roll(self, now_ns: int | None = None) -> bool:
        """Publish the current file if the hour has passed (for writers that went quiet)."""
        hk = hour_key(now_ns if now_ns is not None else time.time_ns())
        if self._fh is not None and self._hour is not None and hk > self._hour:
            self._close_current()
            self._hour = None
            return True
        return False

    def _roll(self, hk: str) -> None:
        self._close_current()
        self._hour = hk
        self._path = self.spool_dir / f"{self.source}-{hk}-{self.instance}.jsonl.gz"
        # "xb": never append to someone else's file
        self._fh = open(self._path, "xb")  # noqa: SIM115
        self._gz = gzip.GzipFile(fileobj=self._fh, mode="wb", compresslevel=6, mtime=0)

    def _close_current(self) -> None:
        if self._fh is None:
            return
        assert self._gz is not None
        self._gz.close()  # writes the gzip trailer; does not close the underlying file
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self._fh.close()
        path = self._path
        self._fh = None
        self._gz = None
        self._path = None
        assert path is not None
        fut = self._pool.submit(publish_raw, path, self.raw_root)
        fut.add_done_callback(self._on_published)
        self._pending.append(fut)

    def _on_published(self, fut: Future) -> None:
        exc = fut.exception()
        if exc is not None:
            log.error("publishing %s spool file failed: %r", self.source, exc)
        else:
            self.published.append(fut.result())

    def close(self) -> None:
        self._close_current()
        for fut in self._pending:
            fut.exception()  # wait; errors already logged
        self._pending.clear()
        self._pool.shutdown(wait=True)


def iter_raw(paths: list[Path]):
    """Yield records from raw .jsonl.gz (or .jsonl) files, skipping a truncated final line."""
    for p in paths:
        opener = gzip.open if p.suffix == ".gz" else open
        with opener(p, "rt", encoding="utf-8") as f:
            lineno = 0
            while True:
                try:
                    line = f.readline()
                except EOFError:  # gzip stream without trailer (crash): stop at last block
                    log.warning("%s: gzip stream truncated after line %d", p.name, lineno)
                    break
                if not line:
                    break
                lineno += 1
                if not line.endswith("\n"):
                    log.warning("%s:%d truncated final line skipped", p.name, lineno)
                    break
                yield json.loads(line)
