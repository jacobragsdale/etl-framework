import sys
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
from builders import DAY, META, Price, PriceInputs, PriceOutputs, copy, module, price_job

import job_framework as jf
from job_framework import changes, contract, ddl, testing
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
        "VERSION",
        "__version__",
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
        "RunId",
        "RunKind",
        "RUN_KIND_LABEL",
        "SCHEDULE_LABEL",
        "TRIGGERED_BY_LABEL",
        "ORCHESTRATOR_RUN_ID_LABEL",
        "REQUEST_ID_LABEL",
        "STANDARD_LABELS",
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
        "ScopeBind",
        "scope",
        "compute",
        "AS_OF",
        "Format",
        "FormatKind",
        "Agg",
        "Aggregate",
        "Step",
        "describe",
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
    assert jf.__version__ == jf.VERSION
    assert testing.__all__ == ["FORBIDDEN", "ContractTests", "frame", "inputs"]


def test_compact_iso_dates_parse_in_interval_ranges() -> None:
    assert Interval.parse("20261105..20261106") == Interval.parse("2026-11-05..2026-11-06")
    assert Interval.parse("20261105") == Interval.day(DAY)


def test_inputs_support_rename_needs_max_rows_batch_on_cacheable_and_copy_on_assign() -> None:
    query = jf.Query(Price, source="db", sql="  sql/prices.sql  ", empty="allow", rename={"security_id": "sec_id"}, batch_on="ids", cacheable=True, needs={"ids": list[str]})
    assert query.providers["db"].query == HERE / "sql" / "prices.sql"
    assert query.providers["db"].rename == {"security_id": "sec_id"}
    assert (query.batch_on, query.cacheable) == ("ids", True)

    file_ds = jf.File(Price, path="prices/{region}.csv", needs={"region": str}, max_rows=10, cacheable=False, empty="allow")
    assert (file_ds.needs, file_ds.max_rows, file_ds.cacheable) == ({"region": str}, 10, False)

    fetched = jf.Fetch(Price, source="api", using=lambda _c: pd.DataFrame(), max_rows=5, batch_on="ids", cacheable=True, needs={"ids": list[str]}, empty="allow")
    assert (fetched.max_rows, fetched.batch_on, fetched.cacheable) == (5, "ids", True)

    shared = jf.Query(Price, source="db", sql="SELECT 1", empty="allow")

    class First(jf.Inputs):
        alpha = shared

    class Second(jf.Inputs):
        beta = shared

    assert First.declared()["alpha"].name == "alpha"
    assert Second.declared()["beta"].name == "beta"
    assert shared.name == ""


def test_contract_refuses_input_with_per_and_propagates_inner_import_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class PerInputs(jf.Inputs):
        prices = jf.Dataset("prices", Price, source="db", query="SELECT 1", per="security_id", empty="allow")

    with pytest.raises(JobError, match=r"declares per="):
        contract.read(module(tmp_path, Meta=META, Inputs=PerInputs, Outputs=PriceOutputs, transform=copy))

    (tmp_path / "contoso_prefix_mod.py").write_text("import contoso_prefix\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    sys.modules.pop("contoso_prefix_mod", None)
    with pytest.raises(ModuleNotFoundError, match="contoso_prefix"):
        contract.load("contoso_prefix_mod")


def test_output_polymorphic_helpers_and_windows_path_traversal() -> None:
    class MixedOutputs(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))
        report = jf.FileSink(Price, destination="files", path="prices/{as_of_date}.csv", write=jf.Replace())
        feed = jf.HttpSink(Price, destination="api", path="/v1/prices", idempotent=True)

    declared = MixedOutputs.declared()
    table, file_sink, http_sink = declared["daily_prices"], declared["report"], declared["feed"]
    assert (table.kind, table.publish_key, table.asset("daily_prices").uri) == ("table", "warehouse", "fi://table/warehouse/daily_prices")
    assert (file_sink.kind, file_sink.publish_key, file_sink.asset("report").uri) == ("file", "file:report", "fi://file/files/prices")
    assert (http_sink.kind, http_sink.publish_key, http_sink.asset("feed").uri) == ("http", "http:feed", "fi://http/api/v1/prices")
    for bad in (r"..\secret.csv", r"sub\..\..\secret.csv", r"C:\secret.csv"):
        with pytest.raises(ValueError, match="relative"):
            jf.FileSink(Price, destination="files", path=bad, write=jf.Replace())


def test_manual_changes_validation_and_replace_where_missing_column() -> None:
    class ZonedEvent(jf.Row):
        event_id: jf.Id
        at: Annotated[datetime, jf.Zone("America/New_York")]

    class ManualEvents(jf.Outputs):
        events = jf.Table(ZonedEvent, destination="warehouse", table="events", key=("event_id",), write=jf.Manual())

    class KeylessManual(jf.Outputs):
        prices = jf.Table(Price, destination="warehouse", table="prices", write=jf.Manual())

    class MatchOutputs(jf.Outputs):
        prices = jf.Table(Price, destination="warehouse", table="prices", write=jf.ReplaceWhere(matching=("security_id",)))

    ny = ZoneInfo("America/New_York")
    # Missing range column
    missing_col = changes.plan(ManualEvents(events=jf.Changes(delete=jf.Delete(within=jf.Range("missing", datetime(2026, 11, 5, tzinfo=UTC), datetime(2026, 11, 6, tzinfo=UTC))))), None)
    assert any("has no column 'missing'" in r for r in missing_col["events"].reasons)
    # Non-date range column
    non_date = changes.plan(ManualEvents(events=jf.Changes(delete=jf.Delete(within=jf.Range("event_id", datetime(2026, 11, 5, tzinfo=UTC), datetime(2026, 11, 6, tzinfo=UTC))))), None)
    assert any("needs a date or datetime column" in r for r in non_date["events"].reasons)
    # DST fall-back range: UTC start < UTC end, but New York wall clock goes 01:30 EDT -> 01:15 EST
    dst_start = datetime(2026, 11, 1, 1, 30, tzinfo=ny, fold=0)
    dst_end = datetime(2026, 11, 1, 1, 15, tzinfo=ny, fold=1)
    dst_bad = changes.plan(ManualEvents(events=jf.Changes(delete=jf.Delete(within=jf.Range("at", dst_start, dst_end)))), None)
    assert any("fall-back" in r for r in dst_bad["events"].reasons)
    # Delete(matching=...) unknown column & naive datetime
    bad_match_col = changes.plan(ManualEvents(events=jf.Changes(delete=jf.Delete(matching=pd.DataFrame({"nope": ["a"]})))), None)
    assert any("has no columns" in r for r in bad_match_col["events"].reasons)
    naive_match = changes.plan(ManualEvents(events=jf.Changes(delete=jf.Delete(matching=pd.DataFrame({"at": [datetime(2026, 11, 5, 9)]})))), None)
    assert any("naive" in r.lower() or "zone" in r.lower() for r in naive_match["events"].reasons)
    # Keyless Manual returning upsert or insert_new
    sample = frame(Price, {"security_id": "XS1", "price_date": DAY, "close": "1.0"})
    keyless_upsert = changes.plan(KeylessManual(prices=jf.Changes(upsert=sample)), None)
    assert any("declares no key" in r for r in keyless_upsert["prices"].reasons)
    keyless_ins_new = changes.plan(KeylessManual(prices=jf.Changes(insert_new=sample)), None)
    assert any("declares no key" in r for r in keyless_ins_new["prices"].reasons)
    # ReplaceWhere(matching=...) when frame is missing the matching column -> SchemaError reason (not KeyError)
    missing_match = changes.plan(MatchOutputs(prices=pd.DataFrame({"price_date": [DAY], "close": [Decimal("1.0")]})), None)
    assert missing_match["prices"].writes is None
    assert missing_match["prices"].reasons


def test_ddl_caps_nvarchar_derives_literal_and_id_lengths_refuses_unbounded_key_and_truncates_names() -> None:
    class RichRow(jf.Row):
        record_id: jf.Id
        side: Literal["bid", "ask"]
        exact_cap: Annotated[str, jf.MaxLength(4000)]
        notes: Annotated[str, jf.MaxLength(5000)]

    mssql = ddl.create_table("dbo.rich_table", RichRow, ("record_id", "side"), "mssql")
    assert "[record_id] NVARCHAR(64) NOT NULL" in mssql
    assert "[side] NVARCHAR(3) NOT NULL" in mssql
    assert "[exact_cap] NVARCHAR(4000) NOT NULL" in mssql
    assert "[notes] NVARCHAR(MAX) NOT NULL" in mssql

    oracle = ddl.create_table("rich_table", RichRow, ("record_id", "side"), "oracle")
    assert '"RECORD_ID" VARCHAR2(64 CHAR) NOT NULL' in oracle
    assert '"SIDE" VARCHAR2(3 CHAR) NOT NULL' in oracle
    assert '"NOTES" CLOB NOT NULL' in oracle

    class UnboundedKey(jf.Row):
        name: str
        close: Annotated[Decimal, jf.Precision(18, 6)]

    with pytest.raises(ValueError, match="MaxLength"):
        ddl.create_table("dbo.bad_pk", UnboundedKey, ("name",), "mssql")
    with pytest.raises(ValueError, match="MaxLength"):
        ddl.create_table("bad_pk", UnboundedKey, ("name",), "oracle")

    with pytest.raises(ValueError, match=r"TABLE or SCHEMA\.TABLE"):
        ddl.ledger("dbo.bad; DROP TABLE x", "mssql")

    long_name = "dbo." + "a" * 124
    long_ddl = ddl.create_table(long_name, RichRow, ("record_id",), "mssql")
    pk_name = long_ddl.split("CONSTRAINT ", 1)[1].split(" ", 1)[0]
    assert len(pk_name) <= 128
    ledger_ddl = ddl.ledger(long_name, "mssql")
    ix_name = ledger_ddl.split("CREATE INDEX ", 1)[1].split(" ", 1)[0]
    assert len(ix_name) <= 128
