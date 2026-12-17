"""Trace a lot of steel both ways (M6): `queries/genealogy.sql`, on either engine.

The SQL does the work; this module fills in what is asked (`trace_ask`),
runs the file's views, and reads back the trace and, for a lot, what the
ERP alone would have suggested (`erp_only_suspects`).

What is asked goes into the SQL as text, so each value is checked against
the shape the ERP gives it first: a lot tag, a customer code, a part
number, a date.

Data-platform code: it never reads `out/truth/` or imports the simulator.
"""

import re
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl

from crestline import query
from crestline.athena import Athena, render, split_statements

GENEALOGY = Path("queries") / "genealogy.sql"

SHAPES = {
    "lot": re.compile(r"LOT-[A-Z0-9]+(?:-[A-Z0-9]+)*-\d{5}"),
    "customer": re.compile(r"[A-Z]{3}"),
    "part": re.compile(r"[A-Z]{3}-\d{4}"),
}


@dataclass(frozen=True)
class Ask:
    """Forward: `lot`. Backward: `customer` and `part`, due dates optional."""

    lot: str | None = None
    customer: str | None = None
    part: str | None = None
    from_date: date | None = None
    to_date: date | None = None

    def __post_init__(self) -> None:
        if (self.lot is None) == (self.customer is None or self.part is None):
            raise ValueError("ask for a lot, or for a customer and a part")
        for name, shape in SHAPES.items():
            value = getattr(self, name)
            if value is not None and not shape.fullmatch(value):
                raise ValueError(f"{name} {value!r} isn't shaped like one")

    @property
    def forward(self) -> bool:
        return self.lot is not None

    def values(self) -> dict[str, str]:
        """The placeholders in `trace_ask`; empty means not asked."""
        return {
            "lot": self.lot or "",
            "customer": self.customer or "",
            "part": self.part or "",
            "from_date": self.from_date.isoformat() if self.from_date else "",
            "to_date": self.to_date.isoformat() if self.to_date else "",
        }


@dataclass
class Trace:
    ask: Ask
    rows: pl.DataFrame  # trace_forward or trace_backward
    erp_only: pl.DataFrame | None  # erp_only_suspects, for a lot
    seconds: float  # the trace's own query, views already in place
    engine: str


def _selects(ask: Ask) -> dict[str, str]:
    if ask.forward:
        return {
            "rows": "select * from trace_forward order by job_num",
            "erp_only": "select * from erp_only_suspects order by job_num",
        }
    return {
        "rows": "select * from trace_backward "
        "order by due_date, job_num, lot_num, sibling_lot_num"
    }


def views(ask: Ask, queries_dir: Path = Path("queries")) -> list[str]:
    """genealogy.sql's `create view` statements, with the ask filled in."""
    sql = render(
        (queries_dir / GENEALOGY.name).read_text(encoding="utf-8"), **ask.values()
    )
    return [s for s in split_statements(sql) if s.startswith("create or replace view")]


def on_duckdb(out_dir: Path, ask: Ask) -> Trace:
    con = query.connect_sources(out_dir)
    for statement in views(ask):
        con.execute(statement)
    found: dict[str, pl.DataFrame] = {}
    seconds = 0.0
    for name, select in _selects(ask).items():
        start = time.perf_counter()
        found[name] = con.sql(select).pl()
        if name == "rows":
            seconds = time.perf_counter() - start
    return Trace(ask, found["rows"], found.get("erp_only"), seconds, "duckdb")


def on_athena(athena: Athena, ask: Ask) -> Trace:
    """The views go in the stack's database, replacing the last ask's."""
    for statement in views(ask):
        athena.execute(statement)
    found: dict[str, pl.DataFrame] = {}
    seconds = 0.0
    for name, select in _selects(ask).items():
        start = time.perf_counter()
        query_id, _ = athena.execute(select)
        if name == "rows":
            seconds = time.perf_counter() - start
        found[name] = athena.fetch(query_id)
    return Trace(ask, found["rows"], found.get("erp_only"), seconds, "athena")


def summary(trace: Trace) -> list[str]:
    """A few lines a person reads first."""
    rows = trace.rows
    if trace.ask.forward:
        jobs = set(rows["job_num"])
        lines = [
            (
                f"{trace.ask.lot}: {len(jobs)} jobs, "
                f"{rows['part_num'].n_unique()} parts, "
                f"{rows['order_num'].n_unique()} orders, "
                f"{rows['customer_code'].n_unique()} customers "
                f"({', '.join(sorted(set(rows['customer_code'])))})"
            )
        ]
        if trace.erp_only is not None:
            guessed = set(trace.erp_only["job_num"])
            lines.append(
                f"The ERP without lots (its material released while the lot was "
                f"newest on the rack): {len(guessed)} jobs, {len(guessed & jobs)} "
                f"of the {len(jobs)}, missing {len(jobs - guessed)}, "
                f"and {len(guessed - jobs)} never cut from it"
            )
    else:
        lots = set(rows["lot_num"])
        siblings = set(rows["sibling_lot_num"].drop_nulls())
        lines = [
            (
                f"{trace.ask.customer} {trace.ask.part}: {rows['job_num'].n_unique()} jobs, "
                f"cut from {len(lots)} lots ({', '.join(sorted(lots))}); "
                f"sibling lots: {', '.join(sorted(siblings)) or 'none'}"
            )
        ]
    lines.append(f"{trace.engine}: the trace's query took {trace.seconds:.2f} s")
    return lines
