"""Score the certificate readings against the answer key (M6 step 4).

Four questions about one extraction run (`<out>/certificates/extracted/<run>/`):

1. **Field by field, by layout.** Every field the model recorded against what
   the certificate really printed (`truth_certificates`): exact for text
   (case and spacing aside) and numbers as printed. Chemistry counts one
   field per element.
2. **What the check said, and why.** Each finding of `crestline certs check`
   is a planted mess (the dock's typo, the missing certificate), an
   extraction miss (the model's reading differs from the certificate), or
   neither, which would be a bug in the check.
3. **What the check missed.** Wrong readings with no finding on their field:
   the misses only the answer key can see.
4. **Cost.** Tokens from the run's logs, at the list price below, per
   certificate, with the time per call.

    uv run python eval/certificates.py [--out out-m6] [--run sonnet-image]

Local only; reads out/truth/.
"""

import argparse
import json
from pathlib import Path

import polars as pl

from crestline.certs import check
from crestline.certs.extract import FIELDS
from crestline.reference.grades import load_grades

# Bedrock on-demand list price for Claude Sonnet 4.6, USD per million tokens
# (input, output). Unverified: check the price page and the bill before
# publishing (`eval/safety_cost.py bill`).
PRICE_PER_MILLION = {"sonnet": (3.00, 15.00)}

# The reading's field -> the answer key's column.
TRUTH_COLUMN = {
    "supplier": "supplier",
    "certificate_number": "certificate_num",
    "certificate_date": "certificate_date",
    "customer_po": "po_num",
    "heat_number": "heat_num",
    "material_grade": "grade",
    "specification": "specification",
    "gauge": "gauge",
    "thickness_in": "thickness_in",
    "sheets": "sheets",
    "weight_lb": "weight_lb",
    "yield_ksi": "yield_ksi",
    "tensile_ksi": "tensile_ksi",
    "elongation_pct": "elongation_pct",
}
assert set(TRUTH_COLUMN) | {"chemistry"} == set(FIELDS)


def same(read, printed) -> bool:
    if read is None or printed is None:
        return read is None and printed is None
    if isinstance(printed, int | float) and not isinstance(printed, bool):
        return isinstance(read, int | float) and abs(read - printed) < 1e-9
    return " ".join(str(read).split()).upper() == " ".join(str(printed).split()).upper()


def field_scores(readings: dict[str, dict], answer: pl.DataFrame) -> pl.DataFrame:
    """One row per certificate and field: what was read, what was printed, right or not."""
    rows = []
    for cert in answer.filter("delivered").iter_rows(named=True):
        reading = readings.get(cert["file"])
        if reading is None:  # not read (yet, or the call failed): counted apart
            continue
        printed = {field: cert[column] for field, column in TRUTH_COLUMN.items()} | {
            f"chemistry.{e}": v for e, v in json.loads(cert["chemistry"]).items()
        }
        printed["certificate_date"] = cert["certificate_date"].isoformat()
        for field, value in printed.items():
            if field.startswith("chemistry."):
                read = (reading.get("chemistry") or {}).get(
                    field.removeprefix("chemistry.")
                )
            else:
                read = reading.get(field)
            rows.append(
                {
                    "file": cert["file"],
                    "lot_num": cert["lot_num"],
                    "layout": cert["layout"],
                    "field": field,
                    "read": None if read is None else str(read),
                    "printed": str(value),
                    "right": same(read, value),
                }
            )
        # Elements read that the certificate doesn't print are wrong too.
        for element in set(reading.get("chemistry") or {}) - set(
            json.loads(cert["chemistry"])
        ):
            rows.append(
                {
                    "file": cert["file"],
                    "lot_num": cert["lot_num"],
                    "layout": cert["layout"],
                    "field": f"chemistry.{element}",
                    "read": str(reading["chemistry"][element]),
                    "printed": None,
                    "right": False,
                }
            )
    schema = {"file": pl.String, "lot_num": pl.String, "layout": pl.String,
              "field": pl.String, "read": pl.String, "printed": pl.String,
              "right": pl.Boolean}  # fmt: skip
    return pl.DataFrame(rows, schema=schema)


def by_layout(scores: pl.DataFrame) -> pl.DataFrame:
    per_cert = scores.group_by("layout", "file").agg(
        pl.col("right").all().alias("perfect")
    )
    return (
        scores.group_by("layout")
        .agg(
            certificates=pl.col("file").n_unique(),
            fields=pl.len(),
            right=pl.col("right").sum(),
        )
        .join(
            per_cert.group_by("layout").agg(perfect=pl.col("perfect").sum()),
            on="layout",
        )
        .with_columns(pct=(100 * pl.col("right") / pl.col("fields")).round(2))
        .sort("layout")
    )


def classify(
    findings: pl.DataFrame, scores: pl.DataFrame, answer: pl.DataFrame, out: Path
) -> pl.DataFrame:
    """Each finding: a planted mess, an extraction miss, or unexplained."""
    real = dict(answer.select("lot_num", "heat_num").iter_rows())
    logged = check.read_receiving(out)
    typos = {
        r["lot_num"]
        for r in logged.iter_rows(named=True)
        if r["heat_num"] != real[r["lot_num"]]
    }
    missing = set(answer.filter(~pl.col("delivered"))["lot_num"])
    wrong = {
        (r["file"], r["field"])
        for r in scores.filter(~pl.col("right")).iter_rows(named=True)
    }
    wrong_files = {file for file, _ in wrong}
    by_heat = answer.filter("delivered").select("file", "supplier", "heat_num")
    siblings_of = {
        r["file"]: set(
            by_heat.filter(
                (pl.col("supplier") == r["supplier"])
                & (pl.col("heat_num") == r["heat_num"])
            )["file"]
        )
        for r in by_heat.iter_rows(named=True)
    }

    def why(f: dict) -> str:
        field = {"material": "material_grade"}.get(f["field"], f["field"])
        if f["kind"] == "missing" and f["lot_num"] in missing:
            return "planted: certificate never arrived"
        if f["kind"] == "missing":
            return "extraction miss: no reading, or its PO misread"
        if f["kind"] == "unmatched":
            return (
                "extraction miss"
                if (f["file"], "customer_po") in wrong
                else "unexplained"
            )
        if f["kind"] == "siblings differ":
            if siblings_of.get(f["file"], set()) & wrong_files:
                return "extraction miss (a sibling's)"
            return "unexplained"
        if (f["file"], field) in wrong or (
            field == "material_grade" and (f["file"], "gauge") in wrong
        ):
            return "extraction miss"
        if f["field"] == "heat_number" and f["lot_num"] in typos:
            return "planted: heat typed wrong at the dock"
        return "unexplained"

    return findings.with_columns(
        why=pl.Series([why(f) for f in findings.iter_rows(named=True)], dtype=pl.String)
    )


def unflagged(scores: pl.DataFrame, findings: pl.DataFrame) -> pl.DataFrame:
    """Wrong readings no finding names: what only the answer key can see."""
    named = {
        (f["file"], {"material": "material_grade"}.get(f["field"], f["field"]))
        for f in findings.iter_rows(named=True)
        if f["file"] is not None and f["field"] is not None
    }
    files_flagged = {
        f["file"]
        for f in findings.iter_rows(named=True)
        if f["kind"] == "siblings differ"
    }
    return scores.filter(~pl.col("right")).filter(
        pl.struct("file", "field").map_elements(
            lambda r: (
                (r["file"], r["field"]) not in named and r["file"] not in files_flagged
            ),
            return_dtype=pl.Boolean,
        )
    )


def cost(out: Path, run: str) -> list[str]:
    model, _, mode = run.partition("-")
    calls = []
    for log in sorted((out / "certificates" / "logs").glob(f"*-{model}-{mode}.jsonl")):
        calls += [
            json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()
        ]
    if not calls:
        return [f"no logs for {run}"]
    tokens_in = sum(c["usage"].get("inputTokens", 0) for c in calls)
    tokens_out = sum(c["usage"].get("outputTokens", 0) for c in calls)
    price_in, price_out = PRICE_PER_MILLION.get(model, (0.0, 0.0))
    dollars = (tokens_in * price_in + tokens_out * price_out) / 1e6
    read = sum(c["fields"] is not None for c in calls)
    seconds = sorted(c["ms"] / 1000 for c in calls)
    return [
        (
            f"Cost ({run}): {len(calls)} calls, {read} readings, {tokens_in:,} tokens in, "
            f"{tokens_out:,} out; ${dollars:.2f} at list price, "
            f"${dollars / max(read, 1):.4f} a certificate (unverified: check the bill)"
        ),
        (
            f"  time per call: median {seconds[len(seconds) // 2]:.1f} s, "
            f"slowest {seconds[-1]:.1f} s"
        ),
    ]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", type=Path, default=Path("out-m6"))
    parser.add_argument("--run", default="sonnet-image")
    args = parser.parse_args(argv)

    answer = pl.read_parquet(args.out / "truth" / "truth_certificates.parquet")
    readings = check.read_extractions(
        args.out / "certificates" / "extracted" / args.run
    )
    scores = field_scores(readings, answer)
    findings = check.findings_frame(
        check.check(
            readings,
            check.read_receiving(args.out),
            check.read_erp_lots(args.out),
            load_grades(),
        )
    )
    findings = classify(findings, scores, answer, args.out)
    missed = unflagged(scores, findings)

    with pl.Config(tbl_rows=-1, tbl_cols=-1, tbl_width_chars=200, fmt_str_lengths=50):
        delivered = answer["delivered"].sum()
        unread = set(answer.filter("delivered")["file"]) - set(readings)
        print(
            f"{answer.height} lots, {delivered} certificates delivered, "
            f"{len(readings)} read in {args.run}, {len(unread)} not read (scored apart)"
        )
        print(
            "\nField accuracy by layout (header: Talus; table: Pinyon; scan: Cobalt Creek)"
        )
        print(by_layout(scores))
        wrong = scores.filter(~pl.col("right"))
        if wrong.height:
            print("\nEvery field read wrong")
            print(wrong.select("layout", "file", "field", "read", "printed"))
        print("\nThe check's findings, and why")
        print(findings.select("lot_num", "file", "kind", "field", "certificate",
                              "receiving", "erp", "why"))  # fmt: skip
        print(findings.group_by("why").len().sort("why"))
        print(f"\nWrong readings the check didn't flag: {missed.height}")
        if missed.height:
            print(missed.select("layout", "file", "field", "read", "printed"))
    print("\n" + "\n".join(cost(args.out, args.run)))


if __name__ == "__main__":
    main()
