from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pytest
from builders import DAY, META, Price, PriceInputs, PriceOutputs, copy, module, price_job

import job_framework as jf
from job_framework import changes, contract
from job_framework.contract import JobError
from job_framework.interval import Interval
from job_framework.testing import frame, inputs

HERE = Path(__file__).parent

# Inputs


def test_a_relative_sql_file_resolves_beside_the_declaring_module() -> None:
    dataset = jf.Query(Price, source="db", sql="sql/prices.sql", empty="allow")
    assert dataset.query == HERE / "sql" / "prices.sql"


def test_any_other_string_is_inline_sql() -> None:
    assert jf.Query(Price, source="db", sql="SELECT 1", empty="allow").query == "SELECT 1"


def test_rename_reads_dot_paths_through_a_provider() -> None:
    dataset = jf.Http(Price, source="pricing", path="/v1/prices", empty="allow", rename={"security_id": "instrument.id"})
    provider = dataset.providers["pricing"]
    assert (provider.source, provider.rename) == ("pricing", {"security_id": "instrument.id"})


def test_an_input_is_named_by_its_attribute_and_given_reads_another() -> None:
    class Inputs(jf.Inputs):
        securities = jf.Query(Price, source="db", sql="SELECT 1", empty="allow")
        prices = jf.Http(Price, source="pricing", path="/v1/prices", needs={"ids": list[str]}, empty="allow").given(ids=securities["security_id"])

    declared = Inputs.declared()
    assert list(declared) == ["securities", "prices"]
    assert "securities" in declared["prices"].depends_on()


def test_an_instance_holds_frames_and_the_day() -> None:
    given = inputs(PriceInputs, as_of="2026-11-05")
    assert given.as_of_date == DAY
    assert list(given.prices.columns) == ["security_id", "price_date", "close"]


def test_a_multi_day_interval_has_no_as_of_date() -> None:
    assert Interval.parse("2026-11-05..2026-11-07").as_of_date is None
    assert Interval.parse("2026-11-05").binds() == {"interval_start": datetime(2026, 11, 5), "interval_end": datetime(2026, 11, 6), "as_of_date": DAY}


def test_an_interval_is_utc() -> None:
    interval = Interval.parse("2026-11-05T00:00:00-05:00..2026-11-06T00:00:00-05:00")
    assert interval.start == datetime(2026, 11, 5, 5, tzinfo=UTC)


# Outputs


def test_a_file_sink_names_its_write_mode() -> None:
    with pytest.raises(TypeError, match="Replace"):
        jf.FileSink(Price, destination="files", path="prices.csv", write=jf.Upsert())  # ty: ignore[invalid-argument-type] -- the mistake under test


def test_an_appended_workbook_is_refused() -> None:
    with pytest.raises(ValueError, match="cannot add to a workbook"):
        jf.FileSink(Price, destination="files", path="prices.xlsx", write=jf.Append())


def test_a_file_sink_path_stays_under_its_root() -> None:
    with pytest.raises(ValueError, match="relative"):
        jf.FileSink(Price, destination="files", path="../prices.csv", write=jf.Replace())


def test_an_http_sink_says_whether_it_is_idempotent() -> None:
    with pytest.raises(TypeError, match="idempotent"):
        jf.HttpSink(Price, destination="api", path="/prices", idempotent="yes")  # ty: ignore[invalid-argument-type] -- the mistake under test


def test_replace_where_date_is_an_alias_for_interval() -> None:
    assert jf.ReplaceWhere(date="price_date") == jf.ReplaceWhere(interval="price_date")
    with pytest.raises(ValueError, match="date or datetime"):
        jf.Table(Price, destination="warehouse", table="t", write=jf.ReplaceWhere(date="close"))


def test_upsert_needs_a_key() -> None:
    with pytest.raises(ValueError, match="key"):
        jf.Table(Price, destination="warehouse", table="t", write=jf.Upsert())


def test_outputs_are_declared_in_order_and_need_every_value() -> None:
    class Outputs(jf.Outputs):
        second = jf.FileSink(Price, destination="files", path="b.csv", write=jf.Replace())
        first = jf.Table(Price, destination="warehouse", table="t", write=jf.Append())

    assert list(Outputs.declared()) == ["second", "first"]
    with pytest.raises(TypeError, match="missing outputs"):
        Outputs(first=pd.DataFrame())


# The contract


def test_a_job_without_meta_is_refused(tmp_path: Path) -> None:
    with pytest.raises(JobError, match="Meta"):
        contract.read(module(tmp_path, Inputs=PriceInputs, Outputs=PriceOutputs, transform=copy))


def test_params_are_optional_but_a_transform_that_takes_them_needs_them(tmp_path: Path) -> None:
    assert price_job(tmp_path).params is None

    def transform(inputs: PriceInputs, params: jf.Params) -> PriceOutputs:
        return copy(inputs)

    with pytest.raises(JobError, match="exports no Params"):
        contract.read(module(tmp_path, Meta=META, Inputs=PriceInputs, Outputs=PriceOutputs, transform=transform))


def test_a_check_of_the_wrong_arity_is_refused(tmp_path: Path) -> None:
    with pytest.raises(JobError, match="check"):
        price_job(tmp_path, check=lambda inputs: [])


# Changes


def test_an_insert_outside_the_delete_is_refused() -> None:
    planned = changes.plan(PriceOutputs(daily_prices=frame(Price, {"security_id": "XS1", "price_date": date(2026, 11, 6), "close": 1})), Interval.day(DAY))
    assert "outside what the delete removes" in planned["daily_prices"].reasons[0]


def test_a_repeated_key_is_refused() -> None:
    row = {"security_id": "XS1", "price_date": DAY, "close": 1}
    planned = changes.plan(PriceOutputs(daily_prices=frame(Price, row, row)), Interval.day(DAY))
    assert "more than once" in planned["daily_prices"].reasons[0]


def test_a_naive_datetime_in_an_output_is_refused() -> None:
    class Stamp(jf.Row):
        at: jf.UtcDatetime

    class Outputs(jf.Outputs):
        stamps = jf.Table(Stamp, destination="warehouse", table="stamps", write=jf.Append())

    planned = changes.plan(Outputs(stamps=pd.DataFrame({"at": [datetime(2026, 11, 5, 9)]})), None)
    assert planned["stamps"].writes is None
    assert changes.conformed_outputs(Outputs, planned) is None


def test_a_date_range_rounds_up_to_whole_days() -> None:
    within = jf.Range("price_date", datetime(2026, 11, 5, tzinfo=UTC), datetime(2026, 11, 6, 12, tzinfo=UTC))
    assert changes.date_bounds(within) == (date(2026, 11, 5), date(2026, 11, 7))


def test_frame_fills_defaults_and_conforms() -> None:
    built = frame(Price, {"security_id": "XS1"}, defaults={"price_date": DAY, "close": "1.5"})
    assert str(built["price_date"].dtype) == "datetime64[ms]"
    assert str(built["close"].dtype) == "decimal128(18, 6)[pyarrow]"
    with pytest.raises(TypeError, match="no columns"):
        frame(Price, {"ticker": "XS1"})


def test_job_code_finds_every_name_on_the_package() -> None:
    names = [
        "Row",
        "Precision",
        "MaxLength",
        "Zone",
        "UtcDatetime",
        "Id",
        "decimal",
        "Meta",
        "Owner",
        "Sla",
        "Runbook",
        "Schedule",
        "Params",
        "Inputs",
        "Outputs",
        "Query",
        "File",
        "Http",
        "Fetch",
        "Dataset",
        "Provider",
        "ShadowRoute",
        "ShadowReport",
        "NextLink",
        "Cursor",
        "FetchContext",
        "compute",
        "AS_OF",
        "Table",
        "FileSink",
        "HttpSink",
        "Append",
        "Replace",
        "ReplaceWhere",
        "Upsert",
        "InsertNew",
        "Manual",
        "Interval",
        "RunError",
        "NotReady",
        "Unavailable",
        "InvalidData",
        "SchemaError",
        "PartialPublishError",
        "ContractError",
        "run",
        "replay",
    ]
    assert [name for name in names if not hasattr(jf, name)] == []
    assert set(names) <= set(jf.__all__)
