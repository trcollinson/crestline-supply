"""Athena traces the bad lot as DuckDB does, row for row (M6 step 3).

queries/genealogy.sql runs unchanged on both engines. DuckDB reads the
backfill's ERP export in OUT; Athena reads the curated tables the poller
merged from the ERP API serving the same backfill. Forward from the bad lot
and backward from each of its jobs, every row must be the same, and the
eval's checks against the answer key must pass on Athena too. Each trace's
query time on both engines is printed (`-s`).

Opt-in, because it runs in AWS: `pytest -m athena`. It needs the ERP stacks
serving M6's backfill, one poll curated, and `crestline athena setup` run.
"""

import os
from pathlib import Path

import polars as pl
import pytest

import genealogy
from crestline import trace
from crestline.athena import Athena

pytestmark = pytest.mark.athena

REPO_ROOT = Path(__file__).resolve().parent.parent
OUT = REPO_ROOT / os.environ.get("CRESTLINE_OUT", "out-m6")


@pytest.fixture(scope="module")
def athena() -> Athena:
    return Athena.from_stack()


@pytest.fixture(scope="module")
def answer() -> dict[str, pl.DataFrame]:
    return genealogy.truth(OUT)


def same(duck: pl.DataFrame, cloud: pl.DataFrame) -> None:
    """Equal row for row, after both are given the same column types and order."""
    columns = sorted(duck.columns)
    assert sorted(cloud.columns) == columns
    duck = duck.select(columns).cast(pl.String).sort(columns, nulls_last=True)
    cloud = cloud.select(columns).cast(pl.String).sort(columns, nulls_last=True)
    assert duck.equals(cloud)


def test_athena_traces_the_bad_lot_as_duckdb_does(athena, answer):
    lot = genealogy.bad_lot(answer)
    ask = trace.Ask(lot=lot)
    duck, cloud = trace.on_duckdb(OUT, ask), trace.on_athena(athena, ask)
    print(f"\nforward {lot}: duckdb {duck.seconds:.2f} s, athena {cloud.seconds:.2f} s")

    same(duck.rows, cloud.rows)
    same(duck.erp_only, cloud.erp_only)
    for job in duck.rows.iter_rows(named=True):
        back = trace.Ask(
            customer=job["customer_code"],
            part=job["part_num"],
            from_date=job["due_date"],
            to_date=job["due_date"],
        )
        duck_back, cloud_back = (
            trace.on_duckdb(OUT, back),
            trace.on_athena(athena, back),
        )
        print(
            f"backward {job['customer_code']} {job['part_num']}: "
            f"duckdb {duck_back.seconds:.2f} s, athena {cloud_back.seconds:.2f} s"
        )
        same(duck_back.rows, cloud_back.rows)


def test_the_eval_passes_on_athena(answer):
    engine = genealogy.Engine("athena", OUT)
    lot = genealogy.bad_lot(answer)
    lines = genealogy.every_lot_forward(engine, answer, lot)
    found, ok = genealogy.bad_lot_both_ways(engine, answer, lot)
    print("\n" + "\n".join(lines + found))

    assert "missed: 0, extra: 0," in lines[1]
    assert lines[2].endswith("missed 0, extra 0")
    assert ok
