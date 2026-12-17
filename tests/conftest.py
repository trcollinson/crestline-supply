import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest

from crestline.mess import ErpMess, MesMess
from crestline.reference import ReferenceData, load_reference_data
from crestline.sim import (
    GeneratedJobs,
    Scenarios,
    build_truth_tables,
    generate_jobs,
    simulate,
)
from crestline.sim.backfill import backfill_window, extraction_time
from crestline.sim.systems import erp, material, mes

REFERENCE_DIR = Path(__file__).resolve().parent.parent / "reference"


@pytest.hookimpl(tryfirst=True)
def pytest_cmdline_main(config):
    """A run that selects the Athena tests runs in one process (no xdist):
    they replace views every test shares (brief_cut, the trace's), so two
    workers would overwrite each other's."""
    markexpr = config.getoption("markexpr", "")
    if "athena" in markexpr and "not athena" not in markexpr:
        config.option.numprocesses = 0
        config.option.dist = "no"


@pytest.fixture
def fake_aws_credentials(monkeypatch, tmp_path):
    """Fake keys, and no access to the real AWS config or profile."""
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-credentials"))
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")


@pytest.fixture(scope="session")
def reference_data() -> ReferenceData:
    return load_reference_data(REFERENCE_DIR)


@dataclass(frozen=True)
class PlantRun:
    """A short backfill's worth of plant history, for the system tests."""

    first_day: date
    last_day: date
    extracted_at: datetime
    jobs: GeneratedJobs
    truth: dict[str, pl.DataFrame]


@pytest.fixture(scope="session")
def plant_run(reference_data) -> PlantRun:
    end = date(2026, 7, 18)  # a Saturday: Mon Jul 6 .. Fri Jul 17
    first_day, last_day = backfill_window(12, end)
    jobs = generate_jobs(reference_data, first_day, last_day, seed=42)
    result = simulate(
        reference_data, jobs, first_day, last_day, seed=42, scenarios=Scenarios()
    )
    return PlantRun(
        first_day=first_day,
        last_day=last_day,
        extracted_at=extraction_time(end),
        jobs=jobs,
        truth=build_truth_tables(result, reference_data),
    )


@pytest.fixture(scope="session")
def scans(plant_run, reference_data) -> pl.DataFrame:
    """The plant run's MES scans, with the default messes."""
    return mes.scan_records(plant_run.truth, reference_data, MesMess(), seed=42)


# The M1 ERP: no duplicate orders, no splits, honest `LastModified`. The tests
# of costing and of the change log run on it; each ERP mess has its own tests
# that turn it on.
M1_ERP = ErpMess(soft_delete_rate=0, job_split_rate=0, lastmodified_skips=[])


@pytest.fixture(scope="session")
def erp_mess() -> Callable[..., ErpMess]:
    """The M1 ERP's settings, with any changes: `erp_mess(labor_post_time=None)`."""
    return lambda **changes: M1_ERP.model_copy(update=changes)


@pytest.fixture(scope="session")
def build_erp_changes(
    plant_run, reference_data, scans
) -> Callable[..., erp.ErpChanges]:
    """The plant run's ERP change log, with other settings or an earlier extract."""
    released_at = dict(
        plant_run.truth["truth_jobs"].select("job_num", "released_at").iter_rows()
    )

    def build(
        mess: ErpMess | None = None, extracted_at: datetime | None = None
    ) -> erp.ErpChanges:
        return erp.build_erp(
            plant_run.jobs,
            released_at,
            scans,
            reference_data,
            mess or M1_ERP,
            extracted_at or plant_run.extracted_at,
            seed=42,
            receipts=material.receiving_records(plant_run.truth),
            lot_tags=material.traveler_lot_tags(plant_run.truth),
        )

    return build


@pytest.fixture(scope="session")
def erp_changes(build_erp_changes) -> erp.ErpChanges:
    """The plant run's ERP change log, with the default messes."""
    return build_erp_changes()


@pytest.fixture(scope="module")
def duckdb_run():
    """The agent's read tools' SQL on DuckDB over ./out (M4 step 3).

    `run(sql_name, parameters)` runs pipelines/agent_tools/sql/<name>.sql with
    the parameters, as the Lambda runs it on Athena; `run.con` is the
    connection, with the margin, downtime, and scrap views built.
    """
    from agent_tools import athena
    from crestline import query

    repo = Path(__file__).resolve().parent.parent
    # The backfill the deployed stacks hold: ./out, or CRESTLINE_OUT=out-m5
    # for M5's (the laser nozzle on), in us-east-1.
    out = repo / os.environ.get("CRESTLINE_OUT", "out")
    if not (out / "mes" / "outbound").exists():
        pytest.skip(f"needs the 90-day backfill in {out}")
    con = query.connect(out, repo / "queries")
    query.run(con, "downtime", repo / "queries").fetchall()
    query.run(con, "scrap", repo / "queries").fetchall()  # M5
    from crestline.athena import render, split_statements

    genealogy = render(
        (repo / "queries" / "genealogy.sql").read_text(encoding="utf-8"),
        lot="", customer="", part="", from_date="", to_date="",
    )  # fmt: skip
    for statement in split_statements(genealogy):  # M6: the trace tools' views
        if statement.startswith("create or replace view"):
            con.execute(statement)

    def run(name: str, parameters: list) -> list[dict]:
        result = con.execute(athena.sql(name), parameters)
        columns = [c[0] for c in result.description]
        return [
            {c: str(v) if hasattr(v, "isoformat") else v for c, v in zip(columns, row)}
            for row in result.fetchall()
        ]

    run.con = con
    return run


@pytest.fixture(scope="session")
def m5_out(tmp_path_factory) -> Path:
    """M5's backfill: 90 days, the laser nozzle on (the brief's tests share it)."""
    import contextlib
    import io

    from crestline.cli import main

    out = tmp_path_factory.mktemp("m5")
    with pytest.MonkeyPatch.context() as mp, contextlib.redirect_stdout(io.StringIO()):
        mp.chdir(REFERENCE_DIR.parent)
        main(
            [
                "sim", "backfill", "--days", "90", "--end", "2026-10-01",
                "--seed", "42", "--out", str(out),
                "--scenarios", "eval/scenarios_nozzle.yaml",
            ]
        )  # fmt: skip
    return out


@pytest.fixture(scope="session")
def m5_facts(m5_out, tmp_path_factory) -> Callable[[date], pl.DataFrame]:
    """The brief's facts over M5's backfill for a morning, each computed once.

    A morning's facts take 10 to 40 s, and the brief's tests ask for the same
    mornings again and again. Each is kept in memory and as a Parquet file in
    the run's temp folder, which every xdist worker shares (their backfills
    are the same seeded run), written under a temporary name and renamed so a
    worker never reads half a file. The look-ahead tests still compute their
    cut copies themselves: that is what they test.
    """
    from crestline.brief import facts

    root = tmp_path_factory.getbasetemp()
    if "PYTEST_XDIST_WORKER" in os.environ:
        root = root.parent
    folder = root / "m5-facts"
    folder.mkdir(exist_ok=True)
    kept: dict[date, pl.DataFrame] = {}
    connection = None

    def facts_for(morning: date) -> pl.DataFrame:
        nonlocal connection
        if morning in kept:
            return kept[morning]
        path = folder / f"{morning.isoformat()}.parquet"
        if path.exists():
            kept[morning] = pl.read_parquet(path)
            return kept[morning]
        with pytest.MonkeyPatch.context() as mp:
            mp.chdir(REFERENCE_DIR.parent)
            if connection is None:
                connection = facts.connect(m5_out, morning)
            kept[morning] = facts.facts(connection, morning)
        partial = path.with_suffix(f".{os.getpid()}.partial")
        kept[morning].write_parquet(partial)
        partial.replace(path)
        return kept[morning]

    return facts_for
