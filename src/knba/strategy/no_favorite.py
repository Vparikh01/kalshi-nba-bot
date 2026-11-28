"""S2 ``no_favorite``: the maker strategy restricted to the favorite's side (PLAN M4).

M2's hypothesis is that resting bids on the favorite (price at or above 50c, often the NO
side) earn the bias edge. This is ``MakerFV`` with ``sides="favorite"``: one implementation,
no forked logic.
"""

from __future__ import annotations

import dataclasses

from knba.strategy.maker_fv import MakerFV, MakerParams


class NoFavorite(MakerFV):
    name = "no_favorite"

    def __init__(self, params: MakerParams, **kw) -> None:
        super().__init__(dataclasses.replace(params, sides="favorite"), id_prefix="nfav", **kw)
