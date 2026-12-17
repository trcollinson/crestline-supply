"""Lot genealogy (M6 step 3): queries/genealogy.sql against the answer key, on DuckDB.

A three-week backfill with the bad lot moved to day 1: the first CRS-14 lot
received in the window, cut in its second week and posted by its third.
"""

from pathlib import Path

import polars as pl
import pytest
from test_backfill import backfill

import genealogy
from crestline import trace

BAD_LOT_FROM_DAY_1 = """
bad_material_lot:
  enabled: true
  start_day: 1
"""


@pytest.fixture(scope="module")
def out(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("genealogy_out")
    scenarios = out.parent / "genealogy_scenarios.yaml"
    scenarios.write_text(BAD_LOT_FROM_DAY_1)
    backfill(out, 21, "2026-07-27", "--scenarios", str(scenarios))
    return out


@pytest.fixture(scope="module")
def answer(out) -> dict[str, pl.DataFrame]:
    return genealogy.truth(out)


@pytest.fixture(scope="module")
def engine(out) -> genealogy.Engine:
    return genealogy.Engine("duckdb", out)


def test_every_lot_links_exactly_the_jobs_cut_from_it(engine, answer):
    lines = genealogy.every_lot_forward(engine, answer, genealogy.bad_lot(answer))

    assert "missed: 0, extra: 0," in lines[1]
    assert lines[2].endswith("missed 0, extra 0")


def test_the_bad_lot_traces_both_ways_exactly(engine, answer):
    lines, ok = genealogy.bad_lot_both_ways(engine, answer, genealogy.bad_lot(answer))

    assert ok, "\n".join(lines)


def test_a_lot_with_siblings_traces_back_to_them(out, answer):
    """The bad lot may have no siblings; this checks the join on a lot that has."""
    lots = answer["truth_lots"]
    heats = (
        lots.group_by("supplier", "heat_num")
        .agg(pl.col("lot_num"))
        .filter(pl.col("lot_num").list.len() > 1)
    )
    traced = (
        (set(family), lot, trace.on_duckdb(out, trace.Ask(lot=lot)).rows)
        for family in heats["lot_num"]
        for lot in sorted(family)
    )
    family, lot, rows = next((f, lot, r) for f, lot, r in traced if r.height)
    job = rows.sort("job_num").row(0, named=True)

    back = trace.on_duckdb(
        out,
        trace.Ask(
            customer=job["customer_code"],
            part=job["part_num"],
            from_date=job["due_date"],
            to_date=job["due_date"],
        ),
    ).rows.filter((pl.col("job_num") == job["job_num"]) & (pl.col("lot_num") == lot))

    assert set(back["sibling_lot_num"]) == family - {lot}


@pytest.mark.parametrize(
    "ask",
    [
        {},
        {"lot": "LOT-CRS-14-47118", "customer": "ALP", "part": "BRK-1042"},
        {"customer": "ALP"},
        {"lot": "LOT-CRS-14-47118'; drop table x; --"},
        {"customer": "alp", "part": "BRK-1042"},
    ],
)
def test_an_ask_is_one_direction_and_shaped_like_the_erps_values(ask):
    with pytest.raises(ValueError):
        trace.Ask(**ask)


def test_the_trace_reads_nothing_but_the_erp():
    """genealogy.sql reads only erp_ views (and its own), so a lot is traced from the ERP alone."""
    sql = Path("queries/genealogy.sql").read_text(encoding="utf-8")
    sources = {
        word
        for word in pl.Series(sql.split()).str.strip_chars("(),;").to_list()
        if word.startswith(("mes_", "machine", "raw_", "truth"))
    }
    assert sources == set()
