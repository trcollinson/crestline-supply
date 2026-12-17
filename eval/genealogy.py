"""Score the lot genealogy (queries/genealogy.sql) against the answer key (M6 step 3).

Three questions, on either engine:

1. **Every lot, forward.** For each lot, are the jobs the ERP links to it the
   jobs really cut from it (`truth_material_consumption`)? A job whose laser
   operation hadn't posted by the extract can't be in the ERP yet (its lot
   tags post with that batch, spec §4.1); those are counted apart, not as
   misses.
2. **The bad lot, both ways.** Forward from `bad_material_lot`'s lot (from
   `truth_events`): its jobs, none missing, none extra. Backward from each
   of those jobs' customer, part, and due date: does the trace name the
   job, every lot it was really cut from, and the bad lot's real siblings
   (`truth_lots`, same supplier and heat)?
3. **The ERP without lots.** `erp_only_suspects` against the bad lot's real
   jobs: found, missed, and taken in for nothing.

The answer key has no customers; a job's order is the truth's, and the
order's customer is the ERP's, fixed when the order was entered.

    uv run python eval/genealogy.py [--out out-m6] [--engine duckdb|athena]

Local, except `--engine athena` (queries in AWS; ask first).
"""

import argparse
from datetime import date
from pathlib import Path

import duckdb
import polars as pl

from crestline import query, trace

ALL_LOT_JOBS = "select lot_num, job_num from lot_jobs"
ALL_SIBLINGS = "select lot_num, sibling_lot_num from lot_siblings"
LASER_POSTED = """
    select distinct jobnum as job_num
    from erp_job_operations
    where workcenter = 'LASER' and opcomplete
"""


def truth(out_dir: Path) -> dict[str, pl.DataFrame]:
    folder = out_dir / "truth"
    return {
        name: pl.read_parquet(folder / f"{name}.parquet")
        for name in ("truth_material_consumption", "truth_lots", "truth_events")
    }


def bad_lot(answer: dict[str, pl.DataFrame]) -> str:
    received = answer["truth_events"].filter(
        (pl.col("scenario") == "bad_material_lot") & (pl.col("event") == "lot_received")
    )
    if received.height != 1:
        raise SystemExit(
            "no bad lot in this backfill: run it with eval/scenarios_bad_lot.yaml"
        )
    return received["detail"][0].split(":")[0]


class Engine:
    """The few queries the eval needs, on DuckDB over OUT or on Athena."""

    def __init__(self, name: str, out_dir: Path) -> None:
        self.name = name
        self.out_dir = out_dir
        if name == "athena":
            from crestline.athena import Athena

            self.athena = Athena.from_stack()
        else:
            self.con = query.connect_sources(out_dir)

    def sql(self, select: str, ask: trace.Ask) -> pl.DataFrame:
        if self.name == "athena":
            for statement in trace.views(ask):
                self.athena.execute(statement)
            query_id, _ = self.athena.execute(select)
            return self.athena.fetch(query_id)
        for statement in trace.views(ask):
            self.con.execute(statement)
        return self.con.sql(select).pl()

    def trace(self, ask: trace.Ask) -> trace.Trace:
        if self.name == "athena":
            return trace.on_athena(self.athena, ask)
        return trace.on_duckdb(self.out_dir, ask)


def every_lot_forward(engine: Engine, answer, lot: str) -> list[str]:
    linked = engine.sql(ALL_LOT_JOBS, trace.Ask(lot=lot))
    posted = set(engine.sql(LASER_POSTED, trace.Ask(lot=lot))["job_num"])
    real = answer["truth_material_consumption"].select("lot_num", "job_num")
    erp_pairs = set(linked.iter_rows())
    true_pairs = set(real.iter_rows())
    missed = true_pairs - erp_pairs
    unposted = {(lot_num, job) for lot_num, job in missed if job not in posted}
    lines = [
        (
            f"Every lot, forward: {real['lot_num'].n_unique()} lots cut, "
            f"{len(true_pairs)} lot-job pairs in the answer key, {len(erp_pairs)} in the ERP"
        ),
        (
            f"  missed: {len(missed - unposted)}, extra: {len(erp_pairs - true_pairs)}, "
            f"not in the ERP yet (laser not posted by the extract): {len(unposted)} "
            f"pairs, {len({job for _, job in unposted})} jobs"
        ),
    ]
    lots = answer["truth_lots"]
    heats = lots.select("lot_num", "supplier", "heat_num")
    true_siblings = {
        (r["lot_num"], r["lot_num_right"])
        for r in heats.join(heats, on=["supplier", "heat_num"])
        .filter(pl.col("lot_num") != pl.col("lot_num_right"))
        .iter_rows(named=True)
    }
    erp_siblings = set(engine.sql(ALL_SIBLINGS, trace.Ask(lot=lot)).iter_rows())
    lines.append(
        f"Every lot's siblings: {len(true_siblings)} pairs in the answer key, "
        f"{len(erp_siblings)} in the ERP, missed {len(true_siblings - erp_siblings)}, "
        f"extra {len(erp_siblings - true_siblings)}"
    )
    return lines


def bad_lot_both_ways(engine: Engine, answer, lot: str) -> tuple[list[str], bool]:
    consumption = answer["truth_material_consumption"]
    lots = answer["truth_lots"]
    real_jobs = set(consumption.filter(pl.col("lot_num") == lot)["job_num"])
    lots_of = {
        job: set(group["lot_num"])
        for (job,), group in consumption.filter(
            pl.col("job_num").is_in(real_jobs)
        ).group_by("job_num")
    }
    row = lots.filter(pl.col("lot_num") == lot).row(0, named=True)
    real_siblings = set(
        lots.filter(
            (pl.col("heat_num") == row["heat_num"])
            & (pl.col("supplier") == row["supplier"])
            & (pl.col("lot_num") != lot)
        )["lot_num"]
    )

    forward = engine.trace(trace.Ask(lot=lot))
    found = set(forward.rows["job_num"])
    ok = found == real_jobs
    lines = [
        (
            f"{lot}, forward ({engine.name}): {len(found)} jobs found of {len(real_jobs)}, "
            f"missed {len(real_jobs - found)}, extra {len(found - real_jobs)}; "
            f"query {forward.seconds:.2f} s"
        ),
        f"  customers: {', '.join(sorted(set(forward.rows['customer_code'])))}",
    ]

    backward_ok = 0
    seconds = []
    for job in forward.rows.sort("job_num").iter_rows(named=True):
        due = date.fromisoformat(str(job["due_date"]))  # Athena's dates come as text
        ask = trace.Ask(
            customer=job["customer_code"],
            part=job["part_num"],
            from_date=due,
            to_date=due,
        )
        back = engine.trace(ask)
        seconds.append(back.seconds)
        mine = back.rows.filter(pl.col("job_num") == job["job_num"])
        siblings = set(
            mine.filter(pl.col("lot_num") == lot)["sibling_lot_num"].drop_nulls()
        )
        right = (
            set(mine["lot_num"]) == lots_of[job["job_num"]]
            and siblings == real_siblings
        )
        backward_ok += right
        if not right:
            lines.append(f"  backward wrong for {job['job_num']}: {mine}")
    ok = ok and backward_ok == len(found)
    lines.append(
        f"{lot}, backward ({engine.name}): {backward_ok} of {len(found)} complaints "
        f"traced to every lot their job was cut from, with the bad lot's "
        f"{len(real_siblings)} sibling lots; queries "
        f"{min(seconds):.2f} to {max(seconds):.2f} s"
    )

    guessed = (
        set(forward.erp_only["job_num"]) if forward.erp_only is not None else set()
    )
    lines.append(
        f"The ERP without lots (released while {lot} was newest on the rack): "
        f"{len(guessed)} jobs; found {len(guessed & real_jobs)} of {len(real_jobs)}, "
        f"missed {len(real_jobs - guessed)}, never cut from it {len(guessed - real_jobs)}"
    )
    return lines, ok


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", type=Path, default=Path("out-m6"))
    parser.add_argument("--engine", choices=["duckdb", "athena"], default="duckdb")
    args = parser.parse_args(argv)

    answer = truth(args.out)
    lot = bad_lot(answer)
    engine = Engine(args.engine, args.out)
    lines = every_lot_forward(engine, answer, lot)
    found, ok = bad_lot_both_ways(engine, answer, lot)
    print("\n".join(lines + found))
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    duckdb.execute("SET TimeZone = 'UTC'")
    main()
