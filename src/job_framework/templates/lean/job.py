"""Daily prices: the close of each security for the run's day, from the source database, written to the warehouse.
A run is for one day; rerunning it replaces that day's rows and leaves every other day's alone."""

from datetime import date
from decimal import Decimal
from typing import Annotated

import job_framework as jf
import pandas as pd

Meta = jf.Meta(owner=jf.Owner(team="Contoso Data", primary="data-oncall", email="data@contoso.com"), runbook="Reports that read daily_prices show yesterday's prices.", schedule="0 6 * * 1-5")


class Price(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    price_date: date
    close: Annotated[Decimal, jf.Precision(18, 6)]


class Inputs(jf.Inputs):
    prices = jf.Query(Price, source="source", sql="sql/prices.sql", empty="not_ready")


class Outputs(jf.Outputs):
    daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))


def transform(inputs: Inputs) -> Outputs:
    prices = inputs.prices.drop_duplicates(["security_id", "price_date"], keep="last")
    return Outputs(daily_prices=prices)


def check(inputs: Inputs, outputs: Outputs) -> list[str]:
    """Reasons not to write, beyond the framework's own checks."""
    reasons: list[str] = []
    if negative := int((outputs.daily_prices["close"] <= 0).sum()):
        reasons.append(f"{negative} prices are zero or negative")
    if inputs.as_of_date is not None and (other := int((outputs.daily_prices["price_date"] != pd.Timestamp(inputs.as_of_date)).sum())):
        reasons.append(f"{other} prices are for a day other than {inputs.as_of_date}")
    return reasons
