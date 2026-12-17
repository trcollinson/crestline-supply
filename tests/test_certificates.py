"""The suppliers' certificates and the dock's typo (M6 step 4), on a five-week backfill."""

import json
from pathlib import Path

import polars as pl
import pypdfium2 as pdfium
import pytest
from test_backfill import backfill

from crestline.mess import CertificatesMess, ReceivingMess
from crestline.reference.grades import load_grades
from crestline.sim.systems import certificates, material

GRADES = load_grades(
    Path(__file__).resolve().parent.parent / "reference" / "material_grades.yaml"
)


def clean_mess(path: Path) -> Path:
    path.write_text("receiving:\n  heat_typos: 0\ncertificates:\n  missing: 0\n")
    return path


@pytest.fixture(scope="module")
def out(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("certs_out")
    backfill(out, 35, "2026-08-07")
    return out


@pytest.fixture(scope="module")
def clean_out(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("certs_clean")
    backfill(
        out, 35, "2026-08-07", "--mess", str(clean_mess(out.parent / "clean.yaml"))
    )
    return out


def truth(out: Path, name: str) -> pl.DataFrame:
    return pl.read_parquet(out / "truth" / f"{name}.parquet")


def receiving(out: Path) -> pl.DataFrame:
    files = sorted((out / "receiving").glob("receiving_*.csv"))
    return pl.concat(pl.read_csv(f, infer_schema=False) for f in files)


def erp_lots(out: Path) -> pl.DataFrame:
    return pl.read_ndjson(
        out / "erp" / "export" / "MaterialLots.jsonl",
        schema_overrides={"HeatNum": pl.String},
    )


def text_of(pdf: Path) -> str:
    return pdfium.PdfDocument(pdf)[0].get_textpage().get_text_range()


# --- The certificates -------------------------------------------------------------


def test_each_lot_has_a_certificate_in_its_suppliers_layout_but_one(out):
    certs = truth(out, "truth_certificates")
    lots = truth(out, "truth_lots")

    assert sorted(certs["lot_num"]) == sorted(lots["lot_num"])
    assert set(certs["supplier"]) == set(
        certificates.LAYOUTS
    )  # all three in the window
    for supplier, layout in certificates.LAYOUTS.items():
        assert set(certs.filter(pl.col("supplier") == supplier)["layout"]) == {layout}
    missing = certs.filter(~pl.col("delivered"))
    assert missing.height == 1 and missing["file"].to_list() == [None]
    delivered = certs.filter("delivered")
    on_disk = sorted(
        str(p.relative_to(out / "certificates" / "inbound"))
        for p in (out / "certificates" / "inbound").glob("*/*.pdf")
    )
    assert sorted(delivered["file"]) == on_disk


def test_the_certificate_states_the_lot_as_it_really_was(out):
    certs = truth(out, "truth_certificates").join(
        truth(out, "truth_lots"), on="lot_num", suffix="_lot"
    )
    for column, lot_column in [
        ("heat_num", "heat_num_lot"),  # the certificate has the heat right, always
        ("po_num", "po_num_lot"),
        ("material_id", "material_id_lot"),
        ("sheets", "sheets_lot"),
        ("weight_lb", "received_lb"),
    ]:
        assert (certs[column] == certs[lot_column]).all(), column
    received_on = (
        certs["received_at_utc"].dt.convert_time_zone("America/Denver").dt.date()
    )
    assert (certs["certificate_date"] < received_on).all()


def test_every_value_is_inside_crestlines_limits(out):
    """The bad lot's included: a certificate can't see flatness."""
    for row in truth(out, "truth_certificates").iter_rows(named=True):
        grade = GRADES[row["material_id"]]
        chemistry = json.loads(row["chemistry"])
        assert list(chemistry) == list(grade.chemistry)
        for element, value in chemistry.items():
            assert grade.chemistry[element].passes(value), (row["lot_num"], element)
        for name, measure in grade.mechanical().items():
            assert measure.passes(row[name]), (row["lot_num"], name)


def test_a_heat_prints_the_same_values_on_every_lot_of_it():
    grade = GRADES["CRS-14"]
    one = certificates.heat_values(grade, "Pinyon Metals", "26B9121", 42)
    assert certificates.heat_values(grade, "Pinyon Metals", "26B9121", 42) == one
    assert certificates.heat_values(grade, "Pinyon Metals", "26B9122", 42) != one
    assert certificates.heat_values(grade, "Talus Steel Supply", "26B9121", 42) != one


def test_talus_types_the_heat_in_the_header_pinyon_only_in_its_tables(out):
    certs = truth(out, "truth_certificates").filter("delivered")
    inbound = out / "certificates" / "inbound"
    for row in certs.iter_rows(named=True):
        text = text_of(inbound / row["file"])
        if row["layout"] == "header":
            assert f"HEAT NO. {row['heat_num']}" in text
        elif row["layout"] == "table":
            header, tables = text.split("Items shipped")
            assert row["heat_num"] not in header
            assert tables.count(row["heat_num"]) == 2  # chemistry and mechanical
        else:
            assert text.strip() == ""  # a scan: nothing to read but the picture
            assert 0.5 <= abs(row["scan_angle_deg"]) <= 3.0


def test_the_pdfs_are_the_same_bytes_every_run(out, tmp_path):
    lots = truth(out, "truth_lots")
    certs = certificates.build_certificates(lots, GRADES, CertificatesMess(), 42)
    first = certificates.write_certificates(certs, 42, tmp_path / "a")
    second = certificates.write_certificates(certs, 42, tmp_path / "b")
    for path in first:
        twin = tmp_path / "b" / path.relative_to(tmp_path / "a")
        assert path.read_bytes() == twin.read_bytes()
    assert len(first) == len(second) == lots.height - 1


def test_no_certificate_goes_missing_with_the_mess_off(clean_out):
    assert truth(clean_out, "truth_certificates")["delivered"].all()


def test_more_missing_certificates_when_asked_never_the_mistyped_lot(out):
    lots = truth(out, "truth_lots")
    never = frozenset(lots["lot_num"][:3])
    certs = certificates.build_certificates(
        lots, GRADES, CertificatesMess(missing=4), 42, never_missing=never
    )
    gone = {c.lot_num for c in certs if not c.delivered}
    assert len(gone) == 4 and not gone & never


# --- The dock's typo --------------------------------------------------------------


def test_one_heat_is_typed_wrong_at_the_dock_and_the_erp_keys_the_same(out):
    real = dict(truth(out, "truth_lots").select("lot_num", "heat_num").iter_rows())
    logged = dict(receiving(out).select("lot_num", "heat_num").iter_rows())
    keyed = dict(erp_lots(out).select("LotNum", "HeatNum").iter_rows())

    wrong = {lot for lot, heat in logged.items() if heat != real[lot]}
    assert len(wrong) == 1
    (lot,) = wrong
    assert keyed == logged  # keyed from the dock's paperwork
    typed, heat = logged[lot], real[lot]
    assert len(typed) == len(heat)
    differ = [i for i in range(len(heat)) if typed[i] != heat[i]]
    swapped = len(differ) == 2 and typed[differ[0]] == heat[differ[1]]
    one_digit = len(differ) == 1 and heat[differ[0]].isdigit()
    assert swapped or one_digit
    # The supplier sent that lot's certificate: the typo is seen on its own.
    certs = truth(out, "truth_certificates")
    assert certs.filter(pl.col("lot_num") == lot)["delivered"].item()


def test_with_the_mess_off_every_heat_is_typed_right(clean_out):
    real = dict(
        truth(clean_out, "truth_lots").select("lot_num", "heat_num").iter_rows()
    )
    logged = dict(receiving(clean_out).select("lot_num", "heat_num").iter_rows())
    assert logged == real


def test_a_typo_is_drawn_on_its_own_stream():
    lots = pl.DataFrame(
        {
            "lot_num": [f"LOT-CRS-14-{n}" for n in range(47001, 47031)],
            "heat_num": [f"26B{n}" for n in range(1000, 1030)],
        }
    )
    two = material.mistyped_heats(lots, ReceivingMess(heat_typos=2), 42)
    assert two == material.mistyped_heats(lots, ReceivingMess(heat_typos=2), 42)
    assert len(two) == 2
    assert material.mistyped_heats(lots, ReceivingMess(heat_typos=0), 42) == {}
