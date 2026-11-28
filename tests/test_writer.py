import gzip
import json
import os
import stat

import pytest

from knba.recorder.writer import RawWriter, finalize_spool, hour_key, iter_raw, publish_raw

H = 3600 * 10**9
T0 = 1_795_770_000 * 10**9  # 2026-11-27T09:00:00Z


def _w(tmp_path, **kw):
    return RawWriter("kalshi_ws", tmp_path / "raw", tmp_path / "spool", instance="t1", **kw)


def test_hour_key():
    assert hour_key(T0) == "20261127T09"


def test_hourly_roll_publishes_gzip_readonly(tmp_path):
    w = _w(tmp_path)
    w.write({"recv_ns": T0, "a": 1})
    w.write({"recv_ns": T0 + 10, "a": 2})
    w.write({"recv_ns": T0 + H, "a": 3})  # next hour -> roll
    w.close()
    files = sorted((tmp_path / "raw" / "kalshi_ws" / "2026-11-27").glob("*.jsonl.gz"))
    assert [f.name for f in files] == [
        "kalshi_ws-20261127T09-t1.jsonl.gz",
        "kalshi_ws-20261127T10-t1.jsonl.gz",
    ]
    for f in files:
        assert not (f.stat().st_mode & (stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH))
    assert [r["a"] for r in iter_raw(files)] == [1, 2, 3]
    assert list((tmp_path / "spool" / "kalshi_ws").iterdir()) == []


def test_publish_never_overwrites(tmp_path):
    w = _w(tmp_path)
    w.write({"recv_ns": T0, "a": 1})
    w.close()
    # A second writer with the same instance id for the same hour must not clobber raw.
    w2 = _w(tmp_path)
    w2.write({"recv_ns": T0, "a": 2})
    path = w2.current_path
    w2._fh.close()
    w2._fh = None
    with pytest.raises(FileExistsError):
        publish_raw(path, tmp_path / "raw")
    files = list((tmp_path / "raw").rglob("*.gz"))
    assert [r["a"] for r in iter_raw(files)] == [1]


def test_requires_int_recv_ns(tmp_path):
    w = _w(tmp_path)
    with pytest.raises(ValueError):
        w.write({"recv_ns": 1.5})
    w.close()


def test_finalize_leftover_spool_and_truncated_line(tmp_path):
    spool = tmp_path / "spool" / "nba"
    spool.mkdir(parents=True)
    f = spool / "nba-20261127T09-crashed.jsonl"
    f.write_text(json.dumps({"recv_ns": T0, "x": 1}) + "\n" + '{"recv_ns": 12, "x"')
    (spool / "empty-20261127T09-z.jsonl").write_text("")
    out = finalize_spool(tmp_path / "spool", tmp_path / "raw")
    assert len(out) == 1 and out[0].name == "nba-20261127T09-crashed.jsonl.gz"
    assert [r["x"] for r in iter_raw(out)] == [1]
    with gzip.open(out[0], "rt") as g:
        assert g.read().endswith('"x"')  # raw bytes preserved verbatim, incl. the torn line
    assert not any(spool.iterdir())


def test_finalize_skips_open_files(tmp_path):
    w = RawWriter("odds", tmp_path / "raw", tmp_path / "spool", instance="live")
    w.write({"recv_ns": T0})
    assert finalize_spool(tmp_path / "spool", tmp_path / "raw", exclude={w.current_path}) == []
    w.close()


def test_open_file_is_exclusive(tmp_path):
    w = _w(tmp_path)
    w.write({"recv_ns": T0})
    w2 = _w(tmp_path)
    with pytest.raises(FileExistsError):
        w2.write({"recv_ns": T0})
    w.close()
    w2._pool.shutdown()


def test_raw_dir_files_untouched_by_writer(tmp_path):
    w = _w(tmp_path)
    w.write({"recv_ns": T0})
    w.close()
    (f,) = list((tmp_path / "raw").rglob("*.gz"))
    before = (f.stat().st_mtime_ns, f.read_bytes())
    w = _w(tmp_path, fsync_interval_s=0)
    w.write({"recv_ns": T0 + 2 * H})
    w.close()
    assert (f.stat().st_mtime_ns, f.read_bytes()) == before
    assert os.access(f, os.R_OK)


def test_spool_is_compressed_and_readable_after_crash(tmp_path):
    """The live spool file is gzip; after a sync everything written is recoverable even though
    the gzip trailer was never written (simulated crash), and finalize publishes it as is."""
    w = _w(tmp_path)
    for i in range(500):
        w.write({"recv_ns": T0 + i, "a": i, "pad": "x" * 200})
    w.sync()
    path = w.current_path
    assert path.name.endswith(".jsonl.gz")
    assert path.stat().st_size < 500 * 200 // 5  # compressed while writing
    crashed = path.with_name("kalshi_ws-20261127T09-crashed.jsonl.gz")
    at_crash = path.read_bytes()  # bytes on disk at "crash" time: no gzip trailer
    crashed.write_bytes(at_crash)
    w.close()
    out = finalize_spool(tmp_path / "spool", tmp_path / "raw")
    assert [p.name for p in out] == ["kalshi_ws-20261127T09-crashed.jsonl.gz"]
    assert out[0].read_bytes() == at_crash  # published verbatim, never recompressed
    assert [r["a"] for r in iter_raw(out)] == list(range(500))


def test_truncated_gzip_mid_block_stops_cleanly(tmp_path):
    w = _w(tmp_path)
    for i in range(100):
        w.write({"recv_ns": T0 + i, "a": i})
    w.sync()
    good = w.current_path.read_bytes()
    for i in range(100, 200):
        w.write({"recv_ns": T0 + i, "a": i})
    w.close()
    full = next((tmp_path / "raw").rglob("*.gz")).read_bytes()
    torn = tmp_path / "torn.jsonl.gz"
    torn.write_bytes(full[: len(good) + 7])  # crash part-way through the next block
    got = [r["a"] for r in iter_raw([torn])]
    assert got[:100] == list(range(100)) and len(got) <= 200
