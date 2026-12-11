import json
from collections.abc import Generator, Mapping
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from builders import CLOCK, DAY, PRICES_SQL, AppendOutputs, FakeSql, Harness, Price, PriceInputs, PriceOutputs, harness, price_job, prices
from fi_core.data import Bind, Provider
from fi_core.data.loader import Loader, Policy
from fi_core.data.source import Transient
from fi_core.files import FileSource
from fi_core.storage import Root
from pydantic import BaseModel

import job_framework as jf
from job_framework import changes, runs, snapshots


def test_a_run_reads_each_sql_source_in_one_read_only_transaction(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path))
    assert result.ok
    assert rig.sql.events == ["begin", "fetch ['as_of_date', 'interval_end', 'interval_start']", "end"]


def test_a_source_a_fixture_answers_is_never_opened(tmp_path: Path) -> None:
    fixture = tmp_path / "fixture"
    fixture.mkdir()
    (fixture / "prices.csv").write_text("security_id,price_date,close\nXS1,2026-11-05,1.5\n", encoding="utf-8")
    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path), layers=(fixture,))
    assert result.record.inputs["prices"].rows == 1
    assert rig.sql.events == []


def test_a_checked_run_saves_its_inputs_and_writes_and_publishes_nothing(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path))
    assert result.record.status == "checked"
    assert result.exit_code == 0
    assert result.snapshot is not None
    assert result.snapshot.root.name == result.record.run_id
    assert (result.snapshot.root / "inputs" / "prices.parquet").exists()
    inserted = result.snapshot.writes()["daily_prices"].insert
    assert inserted is not None
    assert inserted.num_rows == 2
    assert not (tmp_path / "warehouse").exists()


def test_a_publish_writes_the_rows_and_the_ledger_in_one_commit(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path), publish=True)
    assert result.record.status == "published"
    assert rig.table("daily_prices").num_rows == 2
    ledger = rig.table("job_publishes").to_pylist()
    assert [(entry["run_id"], entry["output"], entry["inserted"], entry["framework_version"]) for entry in ledger] == [(result.record.run_id, "daily_prices", 2, jf.VERSION)]


def test_a_rerun_of_a_day_replaces_it(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    rig.run(job, publish=True)
    rig.sql = FakeSql({PRICES_SQL: prices(("XS1", DAY, "102"))})
    assert rig.run(job, publish=True).record.status == "published"
    assert rig.table("daily_prices").column("close").to_pylist() == [Decimal("102.000000")]


def test_an_unscoped_append_runs_once_unless_again(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path, Outputs=AppendOutputs)
    assert rig.run(job, publish=True).record.status == "published"
    refused = rig.run(job, publish=True)
    assert refused.exit_code == 5
    assert "pass --again" in (refused.record.error or "")
    assert rig.table("daily_prices").num_rows == 2
    assert rig.run(job, publish=True, again=True).record.status == "published"
    assert rig.table("daily_prices").num_rows == 4


def test_an_append_guards_by_interval(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path, Outputs=AppendOutputs)
    rig.run(job, publish=True)
    rig.sql = FakeSql({PRICES_SQL: prices(("XS1", date(2026, 11, 6), "1"))})
    assert rig.run(job, publish=True, interval=jf.Interval.day(date(2026, 11, 6))).record.status == "published"


def test_a_run_already_in_the_ledger_is_not_written_twice(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path, Outputs=AppendOutputs)
    result = rig.run(job, publish=True)
    assert result.snapshot is not None
    record = result.record.model_copy(update={"status": "partial", "publishes": {}})
    result.snapshot.save_record(record)
    assert runs.resume(job, result.snapshot, rig.runtime()).status == "published"
    assert rig.table("daily_prices").num_rows == 2


def test_a_transform_that_raises_exits_1_and_names_the_error(tmp_path: Path) -> None:
    def broken(inputs: PriceInputs) -> PriceOutputs:
        raise KeyError(len(inputs.prices))

    result = harness(tmp_path).run(price_job(tmp_path, transform=broken))
    assert result.exit_code == 1
    assert result.record.reasons == []
    assert "the transform raised KeyError" in (result.record.error or "")


def test_an_output_that_does_not_conform_exits_5_and_skips_the_check(tmp_path: Path) -> None:
    seen: list[PriceOutputs] = []

    def wrong(inputs: PriceInputs) -> PriceOutputs:
        return PriceOutputs(daily_prices=inputs.prices.assign(security_id="far too long to fit"))

    def check(inputs: PriceInputs, outputs: PriceOutputs) -> list[str]:
        seen.append(outputs)
        return []

    result = harness(tmp_path).run(price_job(tmp_path, transform=wrong, check=check))
    assert result.exit_code == 5
    assert "MaxLength" in result.record.reasons[0] or "12" in result.record.reasons[0]
    assert seen == []


def test_the_check_sees_the_outputs_as_conformed(tmp_path: Path) -> None:
    seen: list[str] = []

    def check(inputs: PriceInputs, outputs: PriceOutputs) -> list[str]:
        seen.append(str(outputs.daily_prices["close"].dtype))
        return ["the close is suspicious"]

    result = harness(tmp_path).run(price_job(tmp_path, check=check), publish=True)
    assert seen == ["decimal128(18, 6)[pyarrow]"]
    assert result.record.reasons == ["check: the close is suspicious"]
    assert result.exit_code == 5
    assert not (tmp_path / "warehouse" / "daily_prices.parquet").exists()


class Floor(jf.Params):
    floor: Decimal = Decimal(0)


def test_a_check_and_transform_may_take_params(tmp_path: Path) -> None:
    def transform(inputs: PriceInputs, params: Floor) -> PriceOutputs:
        return PriceOutputs(daily_prices=inputs.prices.loc[inputs.prices["close"] >= params.floor])

    def check(inputs: PriceInputs, outputs: PriceOutputs, params: Floor) -> list[str]:
        return [] if (outputs.daily_prices["close"] >= params.floor).all() else ["below the floor"]

    result = harness(tmp_path).run(price_job(tmp_path, transform=transform, check=check, Params=Floor), overrides={"floor": "100"})
    assert result.record.outputs["daily_prices"].rows == {"insert": 1}
    assert result.record.params_sha256 is not None


def test_params_are_strict(tmp_path: Path) -> None:
    def transform(inputs: PriceInputs, params: Floor) -> PriceOutputs:
        return PriceOutputs(daily_prices=inputs.prices)

    result = harness(tmp_path).run(price_job(tmp_path, transform=transform, Params=Floor), overrides={"ceiling": "1"})
    assert result.exit_code == 1
    assert "ceiling" in (result.record.error or "")


def test_a_query_that_needs_as_of_date_refuses_a_multi_day_run(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path), interval=jf.Interval.parse("2026-11-05..2026-11-07"))
    assert result.exit_code == 1
    assert "names as_of_date" in result.record.reasons[0]
    assert rig.sql.events == []


def test_replace_where_on_a_date_column_needs_an_interval(tmp_path: Path) -> None:
    class Unscoped(jf.Inputs):
        prices = jf.Query(Price, source="db", sql="SELECT 1", empty="allow")

    rig = Harness(tmp_path, FakeSql({"SELECT 1": prices(("XS1", DAY, "1"))}))
    result = rig.run(price_job(tmp_path, Inputs=Unscoped, transform=lambda inputs: PriceOutputs(daily_prices=inputs.prices)), interval=None)
    assert result.exit_code == 5
    assert "has none" in result.record.reasons[0]


def test_a_partial_publish_resumes_from_the_snapshot(tmp_path: Path) -> None:
    class Outputs(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))
        report = jf.FileSink(Price, destination="files", path="prices/{as_of_date}.csv", write=jf.Replace())

    job = price_job(tmp_path, Outputs=Outputs, transform=lambda inputs: Outputs(daily_prices=inputs.prices, report=inputs.prices))
    rig = harness(tmp_path)
    rig.broken.add("files")
    status = tmp_path / "status.json"
    failed = rig.run(job, publish=True, status_path=status)
    assert failed.record.status == "partial"
    assert json.loads(status.read_text(encoding="utf-8"))["side_effects"] == "partial"
    assert failed.exit_code == 6
    assert rig.table("daily_prices").num_rows == 2
    rig.broken.clear()
    assert failed.snapshot is not None
    assert runs.resume(job, failed.snapshot, rig.runtime()).status == "published"
    assert (tmp_path / "files" / "prices" / "2026-11-05.csv").exists()
    assert len(rig.table("job_publishes")) == 1


def test_every_run_writes_its_termination_status(tmp_path: Path) -> None:
    status = tmp_path / "status.json"
    harness(tmp_path).run(price_job(tmp_path), status_path=status)
    found = json.loads(status.read_text(encoding="utf-8"))
    assert (found["framework"], found["phase"], found["outcome"], found["side_effects"]) == ("job-framework", "done", "ok", "none")


def test_a_destination_that_cannot_be_reached_fails_a_publish_before_it_loads(tmp_path: Path) -> None:
    status = tmp_path / "status.json"
    rig = harness(tmp_path)
    rig.broken.add("warehouse")
    result = rig.run(price_job(tmp_path), publish=True, status_path=status)
    assert (result.exit_code, rig.sql.events) == (1, [])
    assert json.loads(status.read_text(encoding="utf-8"))["side_effects"] == "none"


def test_a_destination_that_cannot_be_reached_does_not_stop_a_dry_run(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    rig.broken.add("warehouse")
    assert rig.run(price_job(tmp_path)).ok


def test_a_publish_needs_a_snapshot_root(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    runtime = runs.Runtime(None, None, open_loader=rig.loader, open_destination=rig.destination)
    result = runs.run(price_job(tmp_path), runs.Request(interval=jf.Interval.day(DAY), publish=True), runtime)
    assert result.exit_code == 1
    assert "saves its snapshot first" in (result.record.error or "")


def test_a_replay_rereads_nothing_and_diffs_the_writes(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    original = rig.run(job)
    assert original.snapshot is not None
    rig.sql.events.clear()
    same = runs.replay(job, original.snapshot, runs.Request(), snapshot_root=rig.snapshots)
    assert same.same
    assert rig.sql.events == []
    changed = price_job(tmp_path, transform=lambda inputs: PriceOutputs(daily_prices=inputs.prices.assign(close=inputs.prices["close"] * 2)))
    replayed = runs.replay(changed, original.snapshot, runs.Request(), snapshot_root=rig.snapshots)
    assert replayed.diffs["daily_prices"]["insert"].changed == 2


def test_a_run_from_a_saved_run_reads_its_inputs(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    first = rig.run(job)
    assert first.snapshot is not None
    rig.sql.events.clear()
    again = rig.run(job, from_run=first.snapshot)
    assert again.record.from_run == first.record.run_id
    assert rig.sql.events == []


def test_regress_skips_runs_without_frames(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    rig.run(job, publish=True)
    rig.run(job, publish=True, snapshot_mode="metadata_only")
    found, skipped = runs.regress(job, rig.snapshots, last=5)
    assert [entry.diffs for entry in found] == [{}]
    assert skipped == 1


def test_runs_sort_newest_first_and_find_latest_and_prev(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = price_job(tmp_path)
    first, second = rig.run(job), rig.run(job)
    assert snapshots.find(rig.snapshots, "latest").run_id == second.record.run_id
    assert snapshots.find(rig.snapshots, "prev", job.name).run_id == first.record.run_id
    with pytest.raises(LookupError, match="no run"):
        snapshots.find(rig.snapshots, "nope")


def test_a_not_ready_input_exits_3_and_saves_no_frames(tmp_path: Path) -> None:
    class Waiting(jf.Inputs):
        prices = jf.Query(Price, source="db", sql=PRICES_SQL, empty="not_ready")

    rig = Harness(tmp_path, FakeSql({PRICES_SQL: prices()}))
    result = rig.run(price_job(tmp_path, Inputs=Waiting, transform=lambda inputs: PriceOutputs(daily_prices=inputs.prices)))
    assert result.exit_code == 3
    assert result.record.frames_saved is False
    assert result.snapshot is not None
    assert not (result.snapshot.root / "inputs").exists()


def test_a_snapshot_root_reads_back_what_it_saved(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path))
    assert result.snapshot is not None
    saved = snapshots.Snapshot(Root.at(result.snapshot.root.path)).record()
    assert saved == result.record


def test_transform_mutating_inputs_in_place_does_not_corrupt_snapshot_and_stamps_keys(tmp_path: Path) -> None:
    class KeyedInputs(jf.Inputs):
        prices = jf.Query(Price, source="db", sql=PRICES_SQL, key=("security_id", "price_date"), empty="allow")

    def mutating(inputs: KeyedInputs) -> PriceOutputs:
        out = inputs.prices.copy()
        inputs.prices["close"] = inputs.prices["close"] * 0
        inputs.prices["extra"] = "mutated"
        return PriceOutputs(daily_prices=out)

    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path, Inputs=KeyedInputs, transform=mutating))
    assert result.ok
    assert result.snapshot is not None
    assert "extra" not in result.inputs["prices"].columns
    assert result.inputs["prices"]["close"].tolist() == [Decimal("101.500000"), Decimal("99.000000")]
    saved_in = (result.snapshot.root / "inputs" / "prices.parquet").read_arrow_table()
    assert saved_in.column("close").to_pylist() == [Decimal("101.500000"), Decimal("99.000000")]
    assert json.loads((saved_in.schema.metadata or {})[b"fi.key"].decode()) == ["security_id", "price_date"]
    saved_out = (result.snapshot.root / "outputs" / "daily_prices" / "insert.parquet").read_arrow_table()
    assert json.loads((saved_out.schema.metadata or {})[b"fi.key"].decode()) == ["security_id", "price_date"]


def test_run_record_ignores_extra_fields_and_runs_of_skips_corrupt_folders(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    result = rig.run(price_job(tmp_path), again=True, image="contoso.azurecr.io/jobs:0.4.0")
    assert result.snapshot is not None
    raw = json.loads((result.snapshot.root / "run.json").read_bytes().decode())
    assert (raw["schema_version"], raw["again"], raw["snapshot_mode"], raw["image"]) == (1, True, "full", "contoso.azurecr.io/jobs:0.4.0")
    parsed = snapshots.RunRecord.model_validate({**raw, "future_field": "ignored"})
    assert parsed.run_id == result.record.run_id
    # Stray/corrupt folder does not break listing
    corrupt = tmp_path / "snapshots" / result.record.job / "99999999T000000Z-corrupt"
    corrupt.mkdir(parents=True)
    (corrupt / "run.json").write_text("{not json", encoding="utf-8")
    empty_dir = tmp_path / "snapshots" / result.record.job / "99999998T000000Z-empty"
    empty_dir.mkdir(parents=True)
    listed = [snap.run_id for snap in snapshots.runs_of(rig.snapshots)]
    assert listed == [result.record.run_id]


def test_manual_empty_changes_roundtrips_through_snapshot_and_publishes(tmp_path: Path) -> None:
    class ManualOutputs(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.Manual())

    job = price_job(tmp_path, Outputs=ManualOutputs, transform=lambda _i: ManualOutputs(daily_prices=jf.Changes()))
    rig = harness(tmp_path)
    result = rig.run(job, publish=True)
    assert result.record.status == "published"
    assert result.snapshot is not None
    restored = result.snapshot.writes()
    assert "daily_prices" in restored
    assert restored["daily_prices"].tables() == {}
    # Simulate partial record and resume cleanly without KeyError
    partial = result.record.model_copy(update={"status": "partial", "publishes": {}})
    result.snapshot.save_record(partial)
    assert runs.resume(job, result.snapshot, rig.runtime()).status == "published"


def test_transform_and_check_exit_codes_and_regress_error_classification(tmp_path: Path) -> None:
    rig = harness(tmp_path)

    # Unavailable exits 4
    def unavailable(_inputs: PriceInputs) -> PriceOutputs:
        msg = "upstream vendor throttled"
        raise jf.Unavailable(msg)

    unavail = rig.run(price_job(tmp_path, transform=unavailable))
    assert (unavail.exit_code, unavail.record.status) == (4, "failed")

    # Unexpected exception in check exits 1 and records error (not reasons)
    def crashing_check(_inputs: PriceInputs, _outputs: PriceOutputs) -> list[str]:
        msg = "bug in check"
        raise RuntimeError(msg)

    crashed = rig.run(price_job(tmp_path, check=crashing_check))
    assert crashed.exit_code == 1
    assert crashed.record.reasons == []
    assert "the job's check raised RuntimeError" in (crashed.record.error or "")

    # NotReady raised from check after earlier InvalidData must NOT downgrade exit 5 to exit 3
    def not_ready_check(_inputs: PriceInputs, _outputs: PriceOutputs) -> list[str]:
        msg = "late"
        raise jf.NotReady(msg)

    class FailingRow(jf.Outputs):
        daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))

    def wrong_day(inputs: PriceInputs) -> FailingRow:
        return FailingRow(daily_prices=inputs.prices.assign(price_date=date(2026, 11, 6)))

    not_downgraded = rig.run(price_job(tmp_path, Outputs=FailingRow, transform=wrong_day, check=not_ready_check))
    assert not_downgraded.exit_code == 5

    # Regress classifies transform crash on replay as error (exit 1), NOT changed
    good = rig.run(price_job(tmp_path), publish=True)
    assert good.ok
    broken_job = price_job(tmp_path, transform=lambda _i: (_ for _ in ()).throw(RuntimeError("boom")))
    found, _ = runs.regress(broken_job, rig.snapshots, last=1)
    assert len(found) == 1
    assert found[0].error is not None
    assert found[0].diffs == {}
    assert found[0].reasons == []


@dataclass
class FlakyEnterSql:
    answers: Mapping[str, pa.Table]
    failures_remaining: int
    attempts: int = 0
    events: list[str] = field(default_factory=list)

    def fetch(self, query: object, _binds: Mapping[str, Bind], /) -> pa.Table:
        self.events.append("fetch")
        return self.answers[str(query)]

    @contextmanager
    def read_only(self) -> Generator[FlakyEnterSql]:
        self.attempts += 1
        if self.failures_remaining > 0:
            self.failures_remaining -= 1
            msg = "connection reset during begin"
            raise Transient(msg)
        self.events.append("begin")
        yield self
        self.events.append("end")


def test_one_moment_retries_transient_error_on_read_only_enter(tmp_path: Path) -> None:
    flaky = FlakyEnterSql({PRICES_SQL: prices(("XS1", DAY, "101.5"))}, failures_remaining=1)
    loader = Loader({"db": flaky, "file": FileSource()}, policies={"db": Policy(retries=1)}, wait=lambda _: 0.0, sleep=lambda _: None)
    rt = runs.Runtime(None, Root.at(tmp_path / "snapshots"), clock=lambda: CLOCK, open_loader=lambda: nullcontext(loader))
    ok = runs.run(price_job(tmp_path), runs.Request(interval=jf.Interval.day(DAY)), rt)
    assert ok.ok
    assert flaky.attempts == 2

    always_flaky = FlakyEnterSql({PRICES_SQL: prices(("XS1", DAY, "101.5"))}, failures_remaining=2)
    no_retry = Loader({"db": always_flaky, "file": FileSource()}, policies={"db": Policy(retries=0)}, wait=lambda _: 0.0, sleep=lambda _: None)
    rt2 = runs.Runtime(None, Root.at(tmp_path / "snapshots2"), clock=lambda: CLOCK, open_loader=lambda: nullcontext(no_retry))
    failed = runs.run(price_job(tmp_path), runs.Request(interval=jf.Interval.day(DAY)), rt2)
    assert failed.exit_code == 4


def test_scope_problems_oracle_binds_comments_templates_and_missing_interval(tmp_path: Path) -> None:
    oracle_sql = """
    -- %(as_of_date)s in a comment is ignored
    SELECT 'HH24:MI' AS fmt, security_id, price_date, close
    FROM prices
    WHERE price_date = :as_of_date
    """

    class MultiInputs(jf.Inputs):
        prices = jf.Dataset("prices", Price, providers={"a": Provider("db", oracle_sql), "b": Provider("db_b", oracle_sql)}, empty="allow")
        extra = jf.File(Price, path="exports/{interval_start}.csv", empty="allow")

    class TemplatedOutputs(jf.Outputs):
        report = jf.FileSink(Price, destination="files", path="out/{as_of_date}.csv", write=jf.Replace())

    job = price_job(tmp_path, Inputs=MultiInputs, Outputs=TemplatedOutputs, transform=lambda i: TemplatedOutputs(report=i.prices))
    assert runs.scope_problems(job, jf.Interval.day(DAY)) == []
    multi_day = runs.scope_problems(job, jf.Interval.parse("2026-11-05..2026-11-07"))
    # Multi-provider dataset deduplicates repeated scope reason
    assert sum(reason.startswith("prices ") for reason in multi_day) == 1
    assert any(reason.startswith("report ") for reason in multi_day)
    unscoped = runs.scope_problems(job, None)
    assert any("interval_start" in reason for reason in unscoped)
    assert any(reason.startswith("report ") for reason in unscoped)


class DeepConfig(BaseModel):
    code: str = "00001"
    amount: Decimal = Decimal("0.0")
    effective: date = DAY


class DeepParams(jf.Params):
    cfg: DeepConfig = DeepConfig()


def test_read_params_preserves_decimal_date_numeric_string_and_dotted_paths(tmp_path: Path) -> None:
    job = price_job(tmp_path, Params=DeepParams)
    parsed, sha = runs.read_params(job, None, {"cfg.code": "00123", "cfg.amount": "12.34567890123456789", "cfg.effective": "2026-11-06"})
    assert sha is not None
    assert isinstance(parsed, DeepParams)
    assert parsed.cfg.code == "00123"
    assert parsed.cfg.amount == Decimal("12.34567890123456789")
    assert parsed.cfg.effective == date(2026, 11, 6)


def test_compare_writes_tolerances_deletes_and_schema_evolution(tmp_path: Path) -> None:
    job = price_job(tmp_path)
    base = prices(("XS1", DAY, "100.000000"), ("XS2", DAY, "10.000000"))
    shifted = prices(("XS1", DAY, "100.000000"), ("XS2", DAY, "10.100000"))
    w_base = {"daily_prices": changes.Writes(insert=base)}
    w_shifted = {"daily_prices": changes.Writes(insert=shifted)}
    assert "daily_prices" in runs.compare_writes(job, w_base, w_shifted, atol=0.05)
    assert runs.compare_writes(job, w_base, w_shifted, atol=0.11) == {}
    assert runs.compare_writes(job, w_base, w_shifted, rtol=0.02) == {}
    with pytest.raises(ValueError, match="atol"):
        runs.compare_writes(job, w_base, w_shifted, atol=-1.0)
    with pytest.raises(ValueError, match="rtol"):
        runs.compare_writes(job, w_base, w_shifted, rtol=float("nan"))

    # Delete / Range change detected
    d1 = changes.Writes(delete=changes.Removal(within=jf.Range("price_date", datetime(2026, 11, 5, tzinfo=UTC), datetime(2026, 11, 6, tzinfo=UTC))), insert=base)
    d2 = changes.Writes(delete=changes.Removal(within=jf.Range("price_date", datetime(2026, 11, 6, tzinfo=UTC), datetime(2026, 11, 7, tzinfo=UTC))), insert=base)
    del_diffs = runs.compare_writes(job, {"daily_prices": d1}, {"daily_prices": d2})
    assert "delete" in del_diffs["daily_prices"]

    # Schema evolution: added column, removed column, dtype change, decimal scale change, empty-frame column addition
    with_extra = pa.table(
        {"security_id": ["XS1", "XS2"], "price_date": pa.array([DAY, DAY], pa.date32()), "close": pa.array([Decimal("100.00"), Decimal("10.00")], pa.decimal128(18, 2)), "currency": ["USD", "USD"]}
    )
    evo = runs.compare_writes(job, w_base, {"daily_prices": changes.Writes(insert=with_extra)})
    assert evo["daily_prices"]["insert"].changed == 2

    int_to_str_a = pa.table({"security_id": ["XS1"], "price_date": pa.array([DAY], pa.date32()), "close": pa.array([1], pa.int64())})
    int_to_str_b = pa.table({"security_id": ["XS1"], "price_date": pa.array([DAY], pa.date32()), "close": pa.array(["one"], pa.string())})
    dtype_evo = runs.compare_writes(job, {"daily_prices": changes.Writes(insert=int_to_str_a)}, {"daily_prices": changes.Writes(insert=int_to_str_b)})
    assert dtype_evo["daily_prices"]["insert"].changed == 1

    # Same decimal values across different scales compare equal!
    scale2 = pa.table({"security_id": ["XS1", "XS2"], "price_date": pa.array([DAY, DAY], pa.date32()), "close": pa.array([Decimal("100.00"), Decimal("10.00")], pa.decimal128(18, 2))})
    assert runs.compare_writes(job, w_base, {"daily_prices": changes.Writes(insert=scale2)}) == {}

    # Empty frames with schema change still report schema diff cleanly
    empty_a = pa.table({"security_id": pa.array([], pa.string()), "price_date": pa.array([], pa.date32()), "close": pa.array([], pa.decimal128(18, 6))})
    empty_b = pa.table({"security_id": pa.array([], pa.string()), "price_date": pa.array([], pa.date32()), "close": pa.array([], pa.decimal128(18, 6)), "currency": pa.array([], pa.string())})
    empty_evo = runs.compare_writes(job, {"daily_prices": changes.Writes(insert=empty_a)}, {"daily_prices": changes.Writes(insert=empty_b)})
    assert empty_evo["daily_prices"]["insert"].changed == 1
