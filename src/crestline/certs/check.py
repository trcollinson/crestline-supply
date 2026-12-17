"""Check what a model read off each certificate against records it never saw (M6 step 4).

A model's reading is a claim. Every field is held to something the plant
wrote down for itself, or to arithmetic the plant controls, never to a
second model:

- **Which lot.** A certificate names Crestline's purchase order; the dock's
  receiving log ties each PO to the lot it tagged. A certificate whose PO
  no lot has is unmatched; a lot no certificate names is **missing** (the
  supplier never sent it, or it was lost; either way nobody can show what
  that steel is).
- **The paperwork agrees.** Heat number, supplier, material (grade and
  gauge), sheets, and weight against the receiving log, and heat, supplier,
  material, and weight against the ERP's `MaterialLots`. The ERP is keyed
  from the dock's paperwork, so a heat the dock typed wrong is wrong in
  both, and only the certificate disagrees: the check can't say which one is
  right, only that they differ, and someone looks at the steel's tag.
- **The certificate is a certificate.** Every element and property the
  material's grade lists is there and inside Crestline's limits
  (`reference/material_grades.yaml`); the date is no later than the
  receipt.
- **Sibling certificates agree.** A heat's chemistry and properties are the
  heat's, so two certificates for the same supplier and heat must print the
  same numbers; where they don't, one was read wrong.

Data-platform code: it never reads `out/truth/` or imports the simulator.
"""

import json
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from crestline.reference.grades import Grade

MECHANICAL = ("yield_ksi", "tensile_ksi", "elongation_pct")


@dataclass(frozen=True)
class Finding:
    lot_num: str | None
    file: str | None
    kind: str  # missing, unmatched, disagrees, outside limits, not read, siblings differ, late
    field: str | None = None
    certificate: str | None = None
    receiving: str | None = None
    erp: str | None = None


def read_extractions(run: Path) -> dict[str, dict]:
    """Each certificate's reading, by its file (`<supplier>/<name>.pdf`)."""
    return {
        str(path.relative_to(run).with_suffix(".pdf")): json.loads(
            path.read_text(encoding="utf-8")
        )
        for path in sorted(run.glob("*/*.json"))
    }


def read_receiving(out_dir: Path) -> pl.DataFrame:
    """The dock's log, every column as text first: a heat number can look like a number."""
    log = pl.concat(
        pl.read_csv(path, infer_schema=False)
        for path in sorted((out_dir / "receiving").glob("receiving_*.csv"))
    )
    return log.with_columns(
        pl.col("sheets").cast(pl.Int64), pl.col("weight_lb").cast(pl.Float64)
    )


def read_erp_lots(out_dir: Path) -> pl.DataFrame:
    return pl.read_ndjson(
        out_dir / "erp" / "export" / "MaterialLots.jsonl",
        schema_overrides={"HeatNum": pl.String, "PONum": pl.String},
    )


def _same(a, b) -> bool:
    if a is None or b is None:
        return False
    if isinstance(a, int | float) and isinstance(b, int | float):
        return abs(float(a) - float(b)) < 1e-9
    return " ".join(str(a).split()).upper() == " ".join(str(b).split()).upper()


def material_of(reading: dict, grades: dict[str, Grade]) -> str | None:
    """The material ID a certificate's grade and gauge name, if exactly one."""
    found = [
        material
        for material, g in grades.items()
        if _same(reading.get("material_grade"), g.grade)
        and reading.get("gauge") == g.gauge
    ]
    return found[0] if len(found) == 1 else None


def check(
    readings: dict[str, dict],
    receiving: pl.DataFrame,
    erp_lots: pl.DataFrame,
    grades: dict[str, Grade],
) -> list[Finding]:
    findings: list[Finding] = []
    by_po = {row["po_num"]: row for row in receiving.iter_rows(named=True)}
    erp = {row["LotNum"]: row for row in erp_lots.iter_rows(named=True)}
    matched: dict[str, str] = {}  # lot -> file

    for file, reading in readings.items():
        receipt = by_po.get(reading.get("customer_po"))
        if receipt is None:
            findings.append(
                Finding(
                    None, file, "unmatched", "customer_po", reading.get("customer_po")
                )
            )
            continue
        lot = receipt["lot_num"]
        matched[lot] = file
        findings += _against_records(lot, file, reading, receipt, erp.get(lot), grades)
        findings += _against_limits(lot, file, reading, grades.get(receipt["material"]))

    for receipt in receiving.iter_rows(named=True):
        if receipt["lot_num"] not in matched:
            findings.append(Finding(receipt["lot_num"], None, "missing"))

    findings += _siblings(readings, {f: lot for lot, f in matched.items()})
    return findings


def _against_records(
    lot: str, file: str, reading: dict, receipt: dict, erp: dict | None, grades
) -> list[Finding]:
    material = material_of(reading, grades)
    erp = erp or {}
    pairs = [
        # field, certificate's value, receiving's, ERP's (None: the ERP has no such field)
        ("heat_number", reading.get("heat_number"), receipt["heat_num"], erp.get("HeatNum")),
        ("supplier", reading.get("supplier"), receipt["supplier"], erp.get("Supplier")),
        ("material", material, receipt["material"], erp.get("PartNum")),
        ("sheets", reading.get("sheets"), receipt["sheets"], None),
        ("weight_lb", reading.get("weight_lb"), receipt["weight_lb"], erp.get("ReceivedLb")),
    ]  # fmt: skip
    findings = []
    for field, on_cert, logged, keyed in pairs:
        if not _same(on_cert, logged) or (
            keyed is not None and not _same(on_cert, keyed)
        ):
            findings.append(
                Finding(
                    lot,
                    file,
                    "disagrees",
                    field,
                    _text(on_cert),
                    _text(logged),
                    _text(keyed),
                )
            )
    received_on = (
        pl.Series([receipt["received_at"]]).str.to_datetime().dt.date().item()
    )  # local time, no offset: the date is the dock's
    dated = reading.get("certificate_date")
    if dated is None or str(dated) > received_on.isoformat():
        findings.append(
            Finding(
                lot, file, "late", "certificate_date", _text(dated), str(received_on)
            )
        )
    return findings


def _against_limits(
    lot: str, file: str, reading: dict, grade: Grade | None
) -> list[Finding]:
    if grade is None:
        return []
    chemistry = reading.get("chemistry") or {}
    measures = {**{f"chemistry.{e}": m for e, m in grade.chemistry.items()},
                **grade.mechanical()}  # fmt: skip
    findings = []
    for field, measure in measures.items():
        value = (
            chemistry.get(field.removeprefix("chemistry."))
            if field.startswith("chemistry.")
            else reading.get(field)
        )
        if not isinstance(value, int | float):
            findings.append(Finding(lot, file, "not read", field, _text(value)))
        elif not measure.passes(value):
            findings.append(Finding(lot, file, "outside limits", field, _text(value)))
    return findings


def _siblings(readings: dict[str, dict], lot_of: dict[str, str]) -> list[Finding]:
    """Certificates for one supplier and heat must print the same numbers."""
    groups: dict[tuple[str, str], list[str]] = {}
    for file, r in readings.items():
        if file in lot_of and r.get("heat_number") and r.get("supplier"):
            key = (str(r["supplier"]).upper(), str(r["heat_number"]).upper())
            groups.setdefault(key, []).append(file)
    findings = []
    for files in groups.values():
        if len(files) < 2:
            continue
        values = {f: _numbers(readings[f]) for f in files}
        fields = set().union(*values.values())
        for field in sorted(fields):
            seen = {values[f].get(field) for f in files}
            if len(seen) > 1:
                for f in files:
                    findings.append(
                        Finding(
                            lot_of[f],
                            f,
                            "siblings differ",
                            field,
                            _text(values[f].get(field)),
                        )
                    )
    return findings


def _numbers(reading: dict) -> dict[str, float | None]:
    chemistry = reading.get("chemistry") or {}
    return {
        **{f"chemistry.{e}": v for e, v in chemistry.items()},
        **{f: reading.get(f) for f in MECHANICAL},
    }


def _text(value) -> str | None:
    return None if value is None else str(value)


def findings_frame(findings: list[Finding]) -> pl.DataFrame:
    schema = {name: pl.String for name in Finding.__dataclass_fields__}
    return pl.DataFrame([f.__dict__ for f in findings], schema=schema)
