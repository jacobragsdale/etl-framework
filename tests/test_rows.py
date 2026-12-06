from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Annotated

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from builders import Price

import etl_framework as etl
from etl_framework.rows import RowError, SchemaError, conform


def problems(frame: pd.DataFrame, *, naive: str = "in_zone") -> list[str]:
    with pytest.raises(SchemaError) as raised:
        conform(frame, Price, what="prices", naive="reject" if naive == "reject" else "in_zone")
    return raised.value.problems


def test_a_csvs_text_converts_to_every_column_type() -> None:
    text = pd.DataFrame(
        {
            "DAY": pd.Series(["2026-11-05"], dtype=pd.ArrowDtype(pa.string())),
            "security_id": pd.Series(["S1"], dtype=pd.ArrowDtype(pa.string())),
            "price": pd.Series(["100.25"], dtype=pd.ArrowDtype(pa.string())),
            "note": pd.Series([None], dtype=pd.ArrowDtype(pa.string())),
            "booked_at": pd.Series(["2026-11-05T09:30:00"], dtype=pd.ArrowDtype(pa.string())),
        }
    )
    conformed = conform(text, Price, what="prices", naive="in_zone")
    row = conformed.iloc[0]
    assert row["day"] == date(2026, 11, 5)
    assert row["security_id"] == "S1"
    assert row["price"] == Decimal("100.2500")
    assert pd.isna(row["note"])
    assert row["booked_at"].to_pydatetime() == datetime(2026, 11, 5, 14, 30, tzinfo=UTC)
    assert dict(conformed.dtypes) == Price.schema()


def test_an_oracle_date_and_number_convert_when_nothing_is_lost() -> None:
    oracle = pd.DataFrame(
        {
            "day": pd.Series([datetime(2026, 11, 5)], dtype=pd.ArrowDtype(pa.timestamp("us"))),
            "security_id": pd.Series(["S1"], dtype=pd.ArrowDtype(pa.string())),
            "price": pd.Series([Decimal(100)], dtype=pd.ArrowDtype(pa.decimal128(38, 0))),
            "note": pd.Series([None], dtype=pd.ArrowDtype(pa.string())),
            "booked_at": pd.Series([None], dtype=pd.ArrowDtype(pa.timestamp("ms"))),
        }
    )
    assert dict(conform(oracle, Price, what="prices", naive="in_zone").dtypes) == Price.schema()


def test_adr_0001_floats_are_numpy_float64_and_all_other_columns_are_arrow_backed() -> None:
    class Quote(etl.Row):
        id: int
        bid: float
        ask: float | None
        amount: Annotated[Decimal, etl.Precision(18, 4)]
        symbol: str
        active: bool
        trade_date: date
        ts: Annotated[datetime, etl.Zone("UTC")]

    raw = pd.DataFrame(
        {
            "id": [1, 2],
            "bid": [99.5, 100.25],
            "ask": [100.0, None],
            "amount": [Decimal("10.5"), Decimal("20.0")],
            "symbol": ["UST", "CORP"],
            "active": [True, False],
            "trade_date": [date(2026, 11, 5), date(2026, 11, 5)],
            "ts": [datetime(2026, 11, 5, 12, 0, tzinfo=UTC), datetime(2026, 11, 5, 13, 0, tzinfo=UTC)],
        }
    )
    conformed = conform(raw, Quote, what="quotes", naive="reject")
    assert conformed["bid"].dtype == np.dtype("float64")
    assert conformed["ask"].dtype == np.dtype("float64")
    for name in ("id", "amount", "symbol", "active", "trade_date", "ts"):
        assert isinstance(conformed[name].dtype, pd.ArrowDtype)
    assert all(dtype != np.dtype("O") for dtype in conformed.dtypes)


@pytest.mark.parametrize(
    ("column", "series", "problem"),
    [
        ("day", pd.Series([datetime(2026, 11, 5, 9)], dtype=pd.ArrowDtype(pa.timestamp("us"))), "datetimes with a time of day are not dates"),
        ("price", pd.Series([Decimal("1.23456")], dtype=pd.ArrowDtype(pa.decimal128(38, 5))), "1 of 1 values change when stored as decimal128(18, 4)"),
        ("price", pd.Series([1.5], dtype=np.dtype("float64")), "double is inexact"),
        ("price", pd.Series(["1.23456"], dtype=pd.ArrowDtype(pa.string())), "at most 4 decimal places"),
        ("security_id", pd.Series(["S123456789"], dtype=pd.ArrowDtype(pa.string())), "longer than its MaxLength(8)"),
        ("security_id", pd.Series([None], dtype=pd.ArrowDtype(pa.string())), "1 nulls in a column that may not be null"),
        ("security_id", pd.Series([12], dtype=pd.ArrowDtype(pa.int64())), "int64 cannot become string"),
    ],
)
def test_a_value_that_would_change_or_does_not_fit_is_refused(column: str, series: pd.Series, problem: str) -> None:
    frame = pd.DataFrame(
        {
            "day": pd.Series([date(2026, 11, 5)], dtype=pd.ArrowDtype(pa.date32())),
            "security_id": pd.Series(["S1"], dtype=pd.ArrowDtype(pa.string())),
            "price": pd.Series([Decimal(1)], dtype=pd.ArrowDtype(pa.decimal128(18, 4))),
            "note": pd.Series([None], dtype=pd.ArrowDtype(pa.string())),
            "booked_at": pd.Series([None], dtype=pd.ArrowDtype(pa.timestamp("us", tz="UTC"))),
        }
    )
    frame[column] = series
    assert any(problem in found for found in problems(frame))


def test_a_naive_datetime_in_an_output_is_refused() -> None:
    frame = pd.DataFrame(
        {
            "day": pd.Series([date(2026, 11, 5)], dtype=pd.ArrowDtype(pa.date32())),
            "security_id": pd.Series(["S1"], dtype=pd.ArrowDtype(pa.string())),
            "price": pd.Series([Decimal(1)], dtype=pd.ArrowDtype(pa.decimal128(18, 4))),
            "note": pd.Series(["x"], dtype=pd.ArrowDtype(pa.string())),
            "booked_at": pd.Series([datetime(2026, 11, 5, 9)], dtype=pd.ArrowDtype(pa.timestamp("us"))),
        }
    )
    assert problems(frame, naive="reject") == ["booked_at: naive datetimes: give them a zone, as .dt.tz_localize('America/New_York'), or convert them to UTC"]


def test_missing_and_extra_columns_are_named() -> None:
    frame = pd.DataFrame({"day": [date(2026, 11, 5)], "security_id": ["S1"], "extra": [1]})
    assert problems(frame) == ["columns the row does not declare: extra", "missing columns: price, note, booked_at"]


@pytest.mark.parametrize(
    ("annotation", "message"),
    [
        (Decimal, "names its precision and scale"),
        (datetime, "names the zone its naive values are in"),
        (Annotated[datetime, etl.Zone("Mars/Olympus")], "not an IANA time zone"),
        (list[int], "is not a column type"),
        (int | str, "one type, or one type `| None`"),
        (Annotated[int, etl.MaxLength(3)], "does not apply to a int column"),
    ],
)
def test_a_row_declares_its_columns_fully(annotation: object, message: str) -> None:
    with pytest.raises(RowError, match=message):
        type("Bad", (etl.Row,), {"__annotations__": {"value": annotation}})
