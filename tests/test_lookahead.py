"""The look-ahead test CLAUDE.md requires to keep passing."""

import json

import polars as pl
import pytest

from knba.data.curate import Curator
from knba.data.lookahead import LookAheadError, asof_before, assert_no_lookahead
from tests.test_curate import Feed


def test_assert_no_lookahead_rejects_equal_or_later_source():
    ok = pl.DataFrame({"t": [10, 20], "src": [9, 19]})
    assert_no_lookahead(ok, "t", ["src"])
    for bad_src in ([10, 19], [9, 25]):
        with pytest.raises(LookAheadError):
            assert_no_lookahead(pl.DataFrame({"t": [10, 20], "src": bad_src}), "t", ["src"])


def test_asof_before_is_strict():
    times = [10, 20, 30]
    assert asof_before(times, 20) == 0
    assert asof_before(times, 21) == 1
    assert asof_before(times, 10) is None


def test_top_of_book_rows_never_reflect_later_records():
    """Each curated top-of-book row must equal a book rebuilt from records with
    recv_ns <= that row's recv_ns only."""
    f = Feed()
    recs = [
        f.snap([["0.3900", "10.00"]], [["0.6000", "5.00"]]),
        f.delta("yes", "0.4000", "1.00"),
        f.delta("no", "0.6100", "2.00"),
        f.delta("yes", "0.4000", "-1.00"),
        f.ticker("0.3900", "0.3900"),
    ]
    full = Curator()
    for r in recs:
        full.process(r)
    for row in full.rows["top_of_book"]:
        partial = Curator()
        for r in recs:
            if r["recv_ns"] <= row["recv_ns"]:
                partial.process(r)
        assert partial.rows["top_of_book"][-1] == row
    chk = full.rows["tob_checks"][0]
    assert (chk["book_bid"], chk["book_ask"]) == (3900, 3900)
    assert json.loads(recs[-1]["raw"])["type"] == "ticker"
