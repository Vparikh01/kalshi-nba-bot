from decimal import Decimal

import pytest

from knba.money import (
    complement,
    parse_price,
    parse_size,
    price_to_str,
    size_to_str,
)


@pytest.mark.parametrize(
    ("s", "expected"),
    [("0.4000", 4000), ("0.40", 4000), ("0", 0), ("1.0000", 10000), ("0.0001", 1), (55, None)],
)
def test_parse_price(s, expected):
    if expected is None:
        with pytest.raises(ValueError):
            parse_price(s)  # 55 dollars is out of range
    else:
        assert parse_price(s) == expected


def test_parse_price_rejects_excess_precision():
    with pytest.raises(ValueError, match="precision"):
        parse_price("0.40005")


def test_parse_rejects_floats():
    with pytest.raises(TypeError):
        parse_price(0.4)
    with pytest.raises(TypeError):
        parse_size(1.5)


def test_parse_size():
    assert parse_size("26315.24") == 2631524
    assert parse_size("-12.00") == -1200
    assert parse_size(Decimal("3")) == 300
    with pytest.raises(ValueError):
        parse_size("1.005")
    with pytest.raises(ValueError):
        parse_size("abc")


def test_roundtrip_and_complement():
    assert price_to_str(parse_price("0.3900")) == "0.3900"
    assert size_to_str(parse_size("11.99")) == "11.99"
    assert complement(parse_price("0.6100")) == parse_price("0.3900")
