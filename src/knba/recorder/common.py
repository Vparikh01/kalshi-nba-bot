"""Shared helpers for HTTP pollers: record raw responses, skip unchanged bodies."""

from __future__ import annotations

import hashlib
import time

from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter


class ChangeRecorder:
    """Writes a full raw record when a resource's body changes, and a small
    ``unchanged`` marker otherwise (keeps the poll timeline without repeating bodies)."""

    def __init__(self, writer: RawWriter, stats: Stats, source: str) -> None:
        self.writer = writer
        self.stats = stats
        self.source = source
        self._last: dict[str, str] = {}

    def record(
        self,
        resource: str,
        *,
        url: str,
        status: int,
        text: str,
        headers: dict | None = None,
        recv_ns: int | None = None,
        **extra,
    ) -> bool:
        recv_ns = recv_ns if recv_ns is not None else time.time_ns()
        digest = hashlib.sha1(text.encode()).hexdigest()
        base = {
            "recv_ns": recv_ns,
            "resource": resource,
            "url": url,
            "status": status,
            "sha1": digest,
            **extra,
        }
        if headers:
            base["headers"] = headers
        changed = self._last.get(resource) != digest
        if changed or status != 200:
            self.writer.write(base | {"raw": text})
            self._last[resource] = digest
        else:
            self.writer.write(base | {"unchanged": True})
        key = "ok" if status == 200 else "http_error"
        self.stats.inc(f"{self.source}.{key}")
        if status == 200:
            self.stats.touch(self.source, recv_ns)
        return changed

    def error(self, resource: str, err: BaseException, **extra) -> None:
        self.writer.write(
            {
                "recv_ns": time.time_ns(),
                "resource": resource,
                "kind": "error",
                "error": repr(err)[:500],
                **extra,
            }
        )
        self.stats.inc(f"{self.source}.errors")
