import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from builders import DAY, PRICES_SQL, AppendOutputs, FakeSql, Harness, Price, PriceInputs, PriceOutputs, harness, price_job, prices
from fi_core.storage import Root

import job_framework as jf
from job_framework import runs, snapshots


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
    assert "the transform raised KeyError" in result.record.reasons[0]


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
