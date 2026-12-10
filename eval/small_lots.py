"""Small lots that lose money, and why margin by part can't see them.

Crestline prices every part at standard cost for a 25-piece lot plus a 30%
margin (spec section 2.5). Every job pays its setups once, whatever its size,
so a small enough order loses money before anyone cuts a sheet. This script
reports:

- each part's breakeven lot size at standard;
- how many finished jobs lost money, counted four ways, each one more of
  what really happens: the quote (standard cost of the ordered quantity),
  the release (plus the planner's 5% scrap allowance), what shipped (scrap
  means some jobs ship short), and the true cost of what shipped;
- margin by part, the way most plants report it, next to how many of that
  part's jobs lost money.

    uv run python eval/small_lots.py [--out out]

Standard costs come from reference/ and match the ERP's own standard cost
for every job. True cost comes from the answer key in out/truth/, which is
why this lives in eval/.
"""

import argparse
from pathlib import Path

import duckdb

from crestline import query

REFERENCE = Path(__file__).resolve().parent.parent / "reference"

STANDARD_SQL = """
create or replace view part_standard as
select p.part_id,
       p.price,
       p.weight_lb * m.cost_per_lb                                       as material_per_pc,
       sum(r.setup_min / 60 * (t.labor_per_hr + t.machine_burden_per_hr)) as setup_cost,
       sum(r.run_min_per_piece / 60
           * (t.labor_per_hr + t.machine_burden_per_hr))                 as run_per_pc
from ref_parts p
join ref_materials m using (material_id)
join ref_routings r using (part_id, rev)
join ref_rates t using (work_center)
group by all
"""

JOBS_SQL = """
create or replace view small_lot_jobs as
select j.JobNum                                                as job_num,
       j.PartNum                                               as part_id,
       l.OrderQty                                              as qty_ordered,
       j.ProdQty                                               as qty_released,
       j.CompletedQty                                          as qty_completed,
       s.price * l.OrderQty                                    as quote_revenue,
       s.price * least(j.CompletedQty, l.OrderQty)             as shipped_revenue,
       s.setup_cost + l.OrderQty * (s.material_per_pc + s.run_per_pc) as std_ordered,
       s.setup_cost + j.ProdQty * (s.material_per_pc + s.run_per_pc)  as std_released,
       t.total_cost                                            as true_cost
from erp_jobs j
join erp_sales_order_lines l on l.OrderNum = j.OrderNum and l.OrderLine = j.OrderLine
join part_standard s on s.part_id = j.PartNum
join truth_costs t on t.job_num = j.JobNum
where j.JobComplete
"""

LADDER = [
    ("standard cost of what was ordered (the quote)", "std_ordered", "quote_revenue"),
    ("...plus the 5% scrap allowance on the release", "std_released", "quote_revenue"),
    ("...against what shipped", "std_released", "shipped_revenue"),
    ("true cost, against what shipped", "true_cost", "shipped_revenue"),
]


def connect(out_dir: Path) -> duckdb.DuckDBPyConnection:
    con = query.connect(out_dir, query.QUERIES_DIR)
    for name in ["parts", "routings", "rates", "materials"]:
        con.execute(
            f"create or replace view ref_{name} as "
            f"select * from read_csv_auto('{REFERENCE / (name + '.csv')}')"
        )
    con.execute(
        "create or replace view truth_costs as select * from "
        f"read_parquet('{out_dir / 'truth' / 'truth_costs.parquet'}')"
    )
    con.execute(STANDARD_SQL)
    con.execute(JOBS_SQL)
    return con


def ladder(con: duckdb.DuckDBPyConnection) -> list[tuple[str, int, float]]:
    total = con.sql("select count(*) from small_lot_jobs").fetchone()[0]
    rows = []
    for label, cost, revenue in LADDER:
        (losing,) = con.sql(
            f"select count(*) from small_lot_jobs where {cost} > {revenue}"
        ).fetchone()
        rows.append((label, losing, losing / total))
    return rows


def report(con: duckdb.DuckDBPyConnection) -> str:
    total, shipped = con.sql(
        "select count(*), sum(shipped_revenue) from small_lot_jobs"
    ).fetchone()
    lines = [
        f"Small lots: {total:,} finished jobs",
        "",
        "Breakeven lot size at standard",
    ]
    for part, price, setup, variable, breakeven in con.sql(
        """select part_id, price, setup_cost, material_per_pc + run_per_pc,
                  setup_cost / (price - material_per_pc - run_per_pc)
           from part_standard order by 5 desc"""
    ).fetchall():
        lines.append(
            f"  {part:<10} ${price:>6.2f}  setup ${setup:>7.2f}  "
            f"variable ${variable:>5.2f}/pc  breakeven {breakeven:>5.1f} pieces"
        )

    lines += ["", "Jobs that lost money, counting cost as"]
    for label, losing, share in ladder(con):
        lines.append(f"  {label:<50}{losing:>5}  {share:>6.1%}")

    biggest, at_ten, std_loss, true_loss = con.sql(
        """select max(qty_ordered) filter (where std_ordered > quote_revenue),
                  count(*) filter (where std_ordered > quote_revenue and qty_ordered = 10),
                  sum(std_ordered - quote_revenue) filter (where std_ordered > quote_revenue),
                  sum(true_cost - shipped_revenue) filter (where true_cost > shipped_revenue)
           from small_lot_jobs"""
    ).fetchone()
    lines += [
        "",
        f"Losing at the quote: every order was {biggest} pieces or fewer; {at_ten} were orders of 10.",
        (
            f"Loss at standard (quote): ${std_loss:,.2f}. "
            f"Loss at true cost (shipped): ${true_loss:,.2f} on ${shipped:,.2f} shipped."
        ),
        "",
        "Margin by part        jobs  losing at quote  quote margin  true margin",
    ]
    for part, jobs, losing, quote_margin, true_margin in con.sql(
        """select part_id, count(*),
                  count(*) filter (where std_ordered > quote_revenue),
                  1 - sum(std_ordered) / sum(quote_revenue),
                  1 - sum(true_cost) / sum(shipped_revenue)
           from small_lot_jobs group by part_id order by part_id"""
    ).fetchall():
        lines.append(
            f"  {part:<18}{jobs:>6}{losing:>17}{quote_margin:>14.1%}{true_margin:>13.1%}"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", type=Path, default=Path("out"))
    args = parser.parse_args()
    print(report(connect(args.out)))


if __name__ == "__main__":
    main()
