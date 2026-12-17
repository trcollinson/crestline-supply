"""Material lots (M6 step 1): the rack, the laser's draw, the dock's log, and the ERP."""

import sqlite3
from datetime import date
from itertools import pairwise

import duckdb
import polars as pl
import pytest
from conftest import M1_ERP
from test_machines_laser import M1, carrying, metric

from crestline.sim.clock import PLANT_TZ
from crestline.sim.jobs import generate_jobs
from crestline.sim.plant import simulate
from crestline.sim.scenarios import Scenarios
from crestline.sim.systems import erp, machines, material
from crestline.sim.systems.machines import laser
from crestline.sim.truth import build_truth_tables

SEED = 42


@pytest.fixture(scope="module")
def truth(plant_run) -> dict[str, pl.DataFrame]:
    return plant_run.truth


def lots_with_cuts(truth) -> pl.DataFrame:
    """Each lot that was cut: when it was received, first and last cut, in tag order."""
    cuts = (
        truth["truth_material_consumption"]
        .group_by("lot_num")
        .agg(
            first_cut=pl.col("first_cut_at_utc").min(),
            last_cut=pl.col("last_cut_at_utc").max(),
        )
    )
    return truth["truth_lots"].join(cuts, on="lot_num").sort("lot_num")


def test_lots_change_nothing_else_the_plant_does(plant_run, reference_data):
    """Lots draw on their own stream and only listen to the laser."""
    without = simulate(
        reference_data,
        plant_run.jobs,
        plant_run.first_day,
        plant_run.last_day,
        seed=SEED,
        scenarios=Scenarios(),
        lots=False,
    )
    tables = build_truth_tables(without, reference_data)

    assert set(plant_run.truth) - set(tables) == {
        "truth_lots",
        "truth_material_consumption",
    }
    for name, table in tables.items():
        assert table.equals(plant_run.truth[name]), name


def test_every_laser_piece_is_cut_from_a_lot(truth):
    laser_pieces = truth["truth_cycles"].filter(pl.col("machine_id") == "LSR-01")
    consumption = truth["truth_material_consumption"]

    assert consumption["pieces"].sum() == laser_pieces.height
    per_job = laser_pieces.group_by("job_num").len().sort("job_num")
    cut = consumption.group_by("job_num").agg(pl.col("pieces").sum()).sort("job_num")
    assert per_job["len"].to_list() == cut["pieces"].to_list()


def test_the_laser_cuts_the_oldest_open_lot_first(truth):
    """FIFO: within a material, each lot is emptied before the next is opened."""
    lots = lots_with_cuts(truth)
    for (material_id,), group in lots.group_by(["material_id"]):
        rows = group.sort("lot_num").rows(named=True)
        for row in rows:
            assert row["first_cut"] >= row["received_at_utc"], row["lot_num"]
        for earlier, later in pairwise(rows):
            assert earlier["received_at_utc"] <= later["received_at_utc"]
            assert earlier["last_cut"] <= later["first_cut"], (material_id, later)
            assert earlier["sheets_left"] == 0, earlier["lot_num"]


def test_a_job_crosses_into_the_next_lot_when_one_runs_out(truth):
    lots = dict(truth["truth_lots"].select("lot_num", "material_id").iter_rows())
    spans = (
        truth["truth_material_consumption"]
        .group_by("job_num")
        .agg(pl.col("lot_num").sort())
    )
    two = spans.filter(pl.col("lot_num").list.len() == 2)

    assert two.height > 0
    assert spans.filter(pl.col("lot_num").list.len() > 2).height == 0
    for first, second in two["lot_num"]:
        assert lots[first] == lots[second]


def test_sheets_drawn_agree_with_the_laser_sheet_count(plant_run, reference_data):
    """One nesting rule: the lots' sheets are the sheets LSR-01 reports.

    Nearly equal, not equal, for two reasons. The laser starts the window
    with a random program loaded, so its first setup may or may not start a
    fresh sheet. And the next job's setup usually starts in the same second
    as the last job's last piece; the laser's message stream puts a state
    change before a piece within one second, so that piece sometimes counts
    on the new program's sheet, where the lots (rightly) cut it first.
    """
    clock = machines.clocks(M1, SEED, machines.machine_window(plant_run.truth))[
        "LSR-01"
    ]
    _, messages = machines.laser_stream(plant_run.truth, reference_data, clock, SEED)
    counts = [
        metric(m, laser.SHEET_COUNT)
        for m in carrying(list(messages), laser.SHEET_COUNT)
    ]
    drawn = plant_run.truth["truth_material_consumption"]["sheets"].sum()

    assert abs((counts[-1] - counts[0]) - drawn) <= 1 + 0.01 * drawn


def test_lots_are_whole_sheets_and_sibling_lots_share_a_heat(truth, reference_data):
    sheet_lb = {m.material_id: m.sheet_weight_lb for m in reference_data.materials}
    lots = truth["truth_lots"]
    for row in lots.iter_rows(named=True):
        assert row["received_lb"] == row["sheets"] * sheet_lb[row["material_id"]]
        assert 2000 - sheet_lb[row["material_id"]] <= row["received_lb"] <= 6000 + 50
        assert row["lot_num"] == f"LOT-{row['material_id']}-{row['lot_num'][-5:]}"
    heats = lots.group_by("heat_num").agg(
        pl.col("supplier").n_unique(), pl.col("material_id").n_unique()
    )
    assert heats["supplier"].max() == 1 and heats["material_id"].max() == 1


def test_the_rack_is_never_empty_over_the_default_window(reference_data):
    """The plant model never waits for steel, so the reorder points must cover it."""
    first_day, last_day = date(2026, 7, 3), date(2026, 9, 30)
    jobs = generate_jobs(reference_data, first_day, last_day, SEED)
    result = simulate(reference_data, jobs, first_day, last_day, SEED)

    assert result.lot_stockouts == 0
    assert len(result.lots) > 70


# --- The dock's log and the ERP ------------------------------------------------


@pytest.fixture(scope="module")
def receipts(truth) -> pl.DataFrame:
    return material.receiving_records(truth)


def lot_erp(plant_run, reference_data, scans, receipts, **mess) -> erp.ErpChanges:
    released_at = dict(
        plant_run.truth["truth_jobs"].select("job_num", "released_at").iter_rows()
    )
    return erp.build_erp(
        plant_run.jobs,
        released_at,
        scans,
        reference_data,
        M1_ERP.model_copy(update=mess),
        plant_run.extracted_at,
        seed=SEED,
        receipts=receipts,
        lot_tags=material.traveler_lot_tags(plant_run.truth),
    )


def test_the_receiving_log_is_one_file_a_day_in_local_time(
    plant_run, receipts, tmp_path
):
    written = material.write_receiving_files(
        receipts, plant_run.last_day, plant_run.extracted_at, tmp_path
    )
    read = duckdb.sql(
        f"select * from read_csv('{tmp_path}/receiving_*.csv', all_varchar = true)"
    ).pl()

    assert sum(written.values()) == receipts.height == read.height
    local = receipts["received_at"].dt.convert_time_zone(PLANT_TZ.key)
    assert (
        read["received_at"].to_list()
        == local.dt.strftime("%Y-%m-%d %H:%M:%S").to_list()
    )
    assert read["receipt_id"].cast(pl.Int64).to_list() == list(
        range(material.FIRST_RECEIPT_ID, material.FIRST_RECEIPT_ID + read.height)
    )


def test_material_lots_are_the_receiving_log(
    plant_run, reference_data, scans, receipts
):
    tables = lot_erp(plant_run, reference_data, scans, receipts).as_of()
    lots = tables["MaterialLots"]

    assert [r["LotNum"] for r in lots] == receipts["lot_num"].to_list()
    assert [r["HeatNum"] for r in lots] == receipts["heat_num"].to_list()
    assert [r["ReceivedLb"] for r in lots] == receipts["weight_lb"].to_list()


def test_lot_issues_sum_to_the_jobs_issue(plant_run, reference_data, scans, receipts):
    tables = lot_erp(plant_run, reference_data, scans, receipts).as_of()
    issued = {r["JobNum"]: r["IssuedQty"] for r in tables["JobMaterials"]}
    by_job: dict[str, float] = {}
    for row in tables["JobMaterialLots"]:
        by_job[row["JobNum"]] = by_job.get(row["JobNum"], 0) + row["IssuedQty"]

    assert by_job
    for job_num, total in by_job.items():
        assert total == pytest.approx(issued[job_num], abs=1e-6), job_num


def test_a_split_parent_carries_the_whole_cut(
    plant_run, reference_data, scans, receipts
):
    """The floor ran the split job whole under J; J-1 was never cut."""
    tables = lot_erp(
        plant_run, reference_data, scans, receipts, job_split_rate=0.3
    ).as_of()
    issued = {r["JobNum"]: r["IssuedQty"] for r in tables["JobMaterials"]}
    by_job: dict[str, float] = {}
    for row in tables["JobMaterialLots"]:
        by_job[row["JobNum"]] = by_job.get(row["JobNum"], 0) + row["IssuedQty"]
    parents = [j for j in issued if j + erp.SPLIT_SUFFIX in issued and j in by_job]

    assert parents
    assert not any(j.endswith(erp.SPLIT_SUFFIX) for j in by_job)
    for job_num in parents:
        whole = issued[job_num] + issued[job_num + erp.SPLIT_SUFFIX]
        assert by_job[job_num] == pytest.approx(whole, abs=1e-6), job_num


def test_lots_post_with_the_laser_operations_completing_scan(
    plant_run, reference_data, scans, receipts
):
    changes = lot_erp(plant_run, reference_data, scans, receipts).changes
    laser_done: dict[str, object] = {}
    for c in changes:
        is_laser = c.entity == "JobOperations" and c.row["WorkCenter"] == "LASER"
        if is_laser and c.row["OpComplete"]:
            laser_done.setdefault(c.row["JobNum"], c.at)
    lot_rows = [c for c in changes if c.entity == "JobMaterialLots"]
    cut = set(plant_run.truth["truth_material_consumption"]["job_num"])

    assert lot_rows
    for change in lot_rows:
        assert change.row["JobNum"] in cut
        assert change.at == laser_done[change.row["JobNum"]], change.row
    assert {c.row["JobNum"] for c in lot_rows} == set(laser_done) & cut


def test_the_backfill_store_serves_both_lot_entities(
    tmp_path, plant_run, reference_data, scans, receipts
):
    erp.write_erp(lot_erp(plant_run, reference_data, scans, receipts), tmp_path)
    with sqlite3.connect(tmp_path / "erp.db") as db:
        lots = db.execute("select count(*) from MaterialLots").fetchone()[0]
        issues = db.execute("select count(*) from JobMaterialLots").fetchone()[0]

    assert lots == receipts.height and issues > 0
    assert (tmp_path / "export" / "JobMaterialLots.jsonl").exists()
