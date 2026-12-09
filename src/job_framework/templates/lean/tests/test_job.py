from datetime import date
from decimal import Decimal

from job_framework.testing import ContractTests, frame, inputs

from job_framework.templates.lean import job


class TestContract(ContractTests):
    job = job


def test_a_repeated_price_keeps_the_last() -> None:
    prices = frame(job.Price, {"security_id": "XS1", "close": 1}, {"security_id": "XS1", "close": 2}, defaults={"price_date": date(2026, 11, 5)})
    outputs = job.transform(inputs(job.Inputs, as_of="2026-11-05", prices=prices))
    assert outputs.daily_prices["close"].tolist() == [Decimal(2)]


def test_the_check_refuses_a_price_of_zero() -> None:
    given = inputs(job.Inputs, as_of="2026-11-05", prices=frame(job.Price, {"security_id": "XS1", "price_date": date(2026, 11, 5), "close": 0}))
    assert job.check(given, job.transform(given)) == ["1 prices are zero or negative"]
