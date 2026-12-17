"""The suppliers' certificates: one PDF per lot, the way each supplier sends it (M6).

A service center ships each lot with a material test report: who sold it,
the customer's PO, the material and gauge, the heat number, and the heat's
chemistry and mechanical properties. Nothing on it says how flat a sheet
lies, so the bad lot's certificate passes every property like any other.

Derived from the answer key (`truth_lots`), as every interface is:

- **Values per heat.** A heat's chemistry and properties are drawn once,
  on a stream named for the supplier and heat, so sibling lots print the
  same numbers whatever order they arrive in, inside the typical ranges in
  `reference/material_grades.yaml` (and so inside Crestline's limits).
- **Three layouts, one per supplier.** Talus Steel Supply types the heat
  number in the header. Pinyon Metals prints it only in its tables, keyed
  by heat, as a certificate covering several heats would. Cobalt Creek
  Alloys sends scans: the page is printed, scanned at 150 dpi a little
  crooked, and saved as an image, so there is no text to read.
- **One mess** (`certificates.missing`): a lot whose certificate never
  arrives, drawn on its own stream, never the lot whose heat the dock typed
  wrong. The certificate always has the heat right; the dock's typo is in
  the receiving log and the ERP (`material.py`).

The answer key `truth_certificates` holds every printed value, so an
extraction can be scored field by field. PDFs are written with ReportLab's
invariant mode (no timestamps or random IDs) so a backfill stays
byte-identical from run to run.
"""

import io
import json
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pypdfium2 as pdfium
from PIL import Image, ImageDraw, ImageFilter
from reportlab.lib.pagesizes import letter
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen.canvas import Canvas

from crestline.mess import CertificatesMess
from crestline.reference.grades import Grade, Measure
from crestline.rng import make_rng

from .mes import LOCAL_TZ

LAYOUTS = {
    "Talus Steel Supply": "header",
    "Pinyon Metals": "table",
    "Cobalt Creek Alloys": "scan",
}
SCAN_DPI = 150
SHEET_SIZE_IN = (48, 96)


@dataclass
class Certificate:
    """What a certificate says, and which lot it came with (not printed)."""

    lot_num: str
    supplier: str
    layout: str
    certificate_num: str
    certificate_date: date
    po_num: str
    heat_num: str
    material_id: str
    grade: str
    specification: str
    description: str
    gauge: int
    thickness_in: float
    sheets: int
    weight_lb: float
    chemistry: dict[str, float]
    yield_ksi: float
    tensile_ksi: float
    elongation_pct: float
    delivered: bool = True
    file: str | None = None
    scan_angle_deg: float | None = None
    order_num: str = field(default="", repr=False)  # Pinyon's own order number
    printed: dict[str, str] = field(default_factory=dict, repr=False)  # as typed


def heat_values(
    grade: Grade, supplier: str, heat: str, seed: int
) -> tuple[dict[str, float], dict[str, float]]:
    """A heat's chemistry and mechanical properties, the same for every lot of it."""
    rng = make_rng(seed, f"certificates/{supplier}/{heat}")

    def draw(m: Measure) -> float:
        return round(rng.uniform(m.typical_low, m.typical_high), m.decimals)

    chemistry = {element: draw(m) for element, m in grade.chemistry.items()}
    mechanical = {name: draw(m) for name, m in grade.mechanical().items()}
    return chemistry, mechanical


def certificate_date(received_on: date) -> date:
    """The ship date: the working day before the lot arrived."""
    day = received_on - timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def build_certificates(
    lots: pl.DataFrame,
    grades: dict[str, Grade],
    mess: CertificatesMess,
    seed: int,
    never_missing: frozenset[str] = frozenset(),
) -> list[Certificate]:
    """One certificate per lot, in the order the lots arrived."""
    lots = lots.sort("received_at_utc", "lot_num").with_columns(
        received_on=pl.col("received_at_utc").dt.convert_time_zone(LOCAL_TZ).dt.date()
    )
    missing = _missing_lots(lots, mess, seed, never_missing)
    counters: dict[str, int] = {}
    certificates = []
    for lot in lots.iter_rows(named=True):
        supplier = lot["supplier"]
        grade = grades[lot["material_id"]]
        chemistry, mechanical = heat_values(grade, supplier, lot["heat_num"], seed)
        n = counters[supplier] = counters.get(supplier, 0) + 1
        shipped = certificate_date(lot["received_on"])
        certificates.append(
            Certificate(
                lot_num=lot["lot_num"],
                supplier=supplier,
                layout=LAYOUTS[supplier],
                certificate_num=_certificate_num(supplier, n, shipped),
                certificate_date=shipped,
                po_num=lot["po_num"],
                heat_num=lot["heat_num"],
                material_id=lot["material_id"],
                grade=grade.grade,
                specification=grade.specification,
                description=grade.description,
                gauge=grade.gauge,
                thickness_in=grade.thickness_in,
                sheets=lot["sheets"],
                weight_lb=lot["received_lb"],
                chemistry=chemistry,
                delivered=lot["lot_num"] not in missing,
                order_num=f"SO-{57_300 + 7 * n}",
                printed={
                    element: f"{value:.{grade.chemistry[element].decimals}f}"
                    for element, value in chemistry.items()
                },
                **mechanical,
            )
        )
    return certificates


def _missing_lots(
    lots: pl.DataFrame, mess: CertificatesMess, seed: int, never: frozenset[str]
) -> set[str]:
    if mess.missing == 0:
        return set()
    rng = make_rng(seed, "certificate_missing")
    return set(rng.sample(sorted(set(lots["lot_num"]) - never), mess.missing))


def _certificate_num(supplier: str, n: int, shipped: date) -> str:
    if supplier == "Talus Steel Supply":
        return f"T{410_200 + n}"
    if supplier == "Pinyon Metals":
        return f"PM-{shipped:%y%m%d}-{100 + n}"
    return f"CCA-{20_510 + n}"


# --- Writing the PDFs -----------------------------------------------------------


def write_certificates(
    certificates: list[Certificate], seed: int, out_dir: Path
) -> dict[Path, int]:
    """Each delivered certificate as the supplier sends it; returns pages per file."""
    written: dict[Path, int] = {}
    scans = 0
    for cert in certificates:
        if not cert.delivered:
            continue
        folder = out_dir / _slug(cert.supplier)
        folder.mkdir(parents=True, exist_ok=True)
        if cert.layout == "header":
            name, pdf = f"MTR_{cert.certificate_num}.pdf", _pdf(_draw_header, cert)
        elif cert.layout == "table":
            name, pdf = f"{cert.po_num}_certs.pdf", _pdf(_draw_table, cert)
        else:
            scans += 1
            rng = make_rng(seed, f"certificates/scan/{cert.certificate_num}")
            cert.scan_angle_deg = round(rng.uniform(0.5, 3.0) * rng.choice([-1, 1]), 2)
            name = f"SCAN_{cert.certificate_date:%Y%m%d}_{136 + scans:04d}.pdf"
            pdf = _scanned(_pdf(_draw_scan_form, cert), cert.scan_angle_deg, rng)
        path = folder / name
        path.write_bytes(pdf)
        cert.file = f"{folder.name}/{name}"
        written[path] = 1
    return written


def truth_table(certificates: list[Certificate]) -> pl.DataFrame:
    """The answer key: every certificate as printed (or as it would have been)."""
    rows = []
    for cert in certificates:
        row = asdict(cert)
        row.pop("order_num")
        row.pop("printed")
        row["chemistry"] = json.dumps(row["chemistry"])
        rows.append(row)
    overrides = {"file": pl.String, "scan_angle_deg": pl.Float64}
    return pl.DataFrame(rows, schema_overrides=overrides).select(
        "lot_num", "supplier", "layout", "delivered", "file", "scan_angle_deg",
        "certificate_num", "certificate_date", "po_num", "heat_num", "material_id",
        "grade", "specification", "description", "gauge", "thickness_in",
        "sheets", "weight_lb", "chemistry", "yield_ksi", "tensile_ksi",
        "elongation_pct",
    )  # fmt: skip


def _slug(supplier: str) -> str:
    return supplier.lower().replace(" ", "-")


def _pdf(draw: Callable[[Canvas, Certificate], None], cert: Certificate) -> bytes:
    buffer = io.BytesIO()
    canvas = Canvas(buffer, pagesize=letter, invariant=1)
    canvas.setTitle(f"Certificate {cert.certificate_num}")
    draw(canvas, cert)
    canvas.showPage()
    canvas.save()
    return buffer.getvalue()


def _scanned(pdf: bytes, angle: float, rng) -> bytes:
    """The page printed, then scanned crooked: an image, with no text layer."""
    page = pdfium.PdfDocument(pdf)[0]
    image = page.render(scale=SCAN_DPI / 72).to_pil().convert("L")
    image = image.rotate(angle, resample=Image.BICUBIC, fillcolor=255)
    draw = ImageDraw.Draw(image)
    width, height = image.size
    for _ in range(1500):  # toner specks and dust on the glass
        x, y = rng.randrange(width), rng.randrange(height)
        draw.point((x, y), fill=rng.randrange(60, 200))
    image = image.filter(ImageFilter.GaussianBlur(0.7)).point(lambda v: 30 + v * 0.85)
    jpeg = io.BytesIO()
    image.save(jpeg, format="JPEG", quality=70)
    jpeg.seek(0)
    buffer = io.BytesIO()
    canvas = Canvas(buffer, pagesize=letter, invariant=1)
    canvas.drawImage(ImageReader(jpeg), 0, 0, width=letter[0], height=letter[1])
    canvas.showPage()
    canvas.save()
    return buffer.getvalue()


# --- The three layouts ----------------------------------------------------------

LEFT, RIGHT, TOP = 54, 558, 738


def _table(
    c: Canvas,
    x: float,
    y: float,
    widths: list[float],
    rows: list[list[str]],
    height: float = 18,
    font: str = "Helvetica",
) -> float:
    """A ruled table, first row bold; returns the y under it."""
    bold = {"Times-Roman": "Times-Bold"}.get(font, f"{font}-Bold")
    for r, row in enumerate(rows):
        c.setFont(bold if r == 0 else font, 8.5 if r == 0 else 9.5)
        left = x
        for width, text in zip(widths, row, strict=True):
            c.rect(left, y - height, width, height)
            c.drawCentredString(left + width / 2, y - height + 5.5, text)
            left += width
        y -= height
    return y


def _size(cert: Certificate) -> str:
    return (
        f"{cert.gauge} ga ({cert.thickness_in:.4f} in) x "
        f"{SHEET_SIZE_IN[0]} in x {SHEET_SIZE_IN[1]} in"
    )


def _chemistry_rows(cert: Certificate) -> list[list[str]]:
    elements = list(cert.chemistry)
    return [elements, [cert.printed[e] for e in elements]]


def _draw_header(c: Canvas, cert: Certificate) -> None:
    """Talus Steel Supply: the heat number in the header, big."""
    c.setFont("Helvetica-Bold", 18)
    c.drawString(LEFT, TOP, "TALUS STEEL SUPPLY")
    c.setFont("Helvetica", 9)
    c.drawString(LEFT, TOP - 14, "Flat-rolled steel service center")
    c.setFont("Helvetica-Bold", 12)
    c.drawRightString(RIGHT, TOP, "CERTIFIED MATERIAL TEST REPORT")
    c.setFont("Helvetica", 10)
    c.drawRightString(RIGHT, TOP - 16, f"Certificate No. {cert.certificate_num}")
    c.drawRightString(RIGHT, TOP - 30, f"Date: {cert.certificate_date:%m/%d/%Y}")
    c.setFont("Helvetica-Bold", 14)
    c.drawRightString(RIGHT, TOP - 56, f"HEAT NO. {cert.heat_num}")

    c.setFont("Helvetica", 10)
    y = TOP - 90
    for label, value in [
        ("Sold to", "Crestline Supply, Plant 10"),
        ("Customer PO", cert.po_num),
        ("Material", cert.description),
        ("Specification", f"{cert.specification} {cert.grade}"),
        ("Size", _size(cert)),
        ("Quantity", f"{cert.sheets} sheets"),
        ("Net weight", f"{cert.weight_lb:,.0f} lb"),
    ]:
        c.drawString(LEFT, y, f"{label}:")
        c.drawString(LEFT + 90, y, value)
        y -= 15

    y -= 15
    c.setFont("Helvetica-Bold", 10)
    c.drawString(LEFT, y, "CHEMICAL ANALYSIS (weight %)")
    rows = _chemistry_rows(cert)
    y = _table(c, LEFT, y - 6, [56] * len(rows[0]), rows)

    y -= 24
    c.setFont("Helvetica-Bold", 10)
    c.drawString(LEFT, y, "MECHANICAL PROPERTIES")
    y = _table(
        c,
        LEFT,
        y - 6,
        [150, 150, 150],
        [
            [
                "Yield strength (ksi)",
                "Tensile strength (ksi)",
                "Elongation in 2 in (%)",
            ],
            [
                f"{cert.yield_ksi:.1f}",
                f"{cert.tensile_ksi:.1f}",
                f"{cert.elongation_pct:.0f}",
            ],
        ],
    )
    c.setFont("Helvetica", 8.5)
    c.drawString(
        LEFT,
        y - 30,
        "We certify that the material described above was tested in accordance with the",
    )
    c.drawString(
        LEFT, y - 41, "specification named and that the results shown are correct."
    )
    c.drawString(LEFT, y - 70, "Quality Assurance, Talus Steel Supply")


def _draw_table(c: Canvas, cert: Certificate) -> None:
    """Pinyon Metals: no heat in the header; every table keyed by heat."""
    c.setFont("Times-Bold", 20)
    c.drawString(LEFT, TOP, "Pinyon Metals")
    c.setFont("Times-Roman", 11)
    c.drawString(LEFT, TOP - 16, "Material Certification")
    c.setFont("Times-Roman", 10)
    for i, (label, value) in enumerate(
        [
            ("Cert", cert.certificate_num),
            ("Date", f"{cert.certificate_date:%d-%b-%Y}"),
            ("Our order", cert.order_num),
            ("Your PO", cert.po_num),
            ("Ship to", "Crestline Supply - Plant 10"),
        ]
    ):
        c.drawRightString(RIGHT - 150, TOP - 14 * i, f"{label}:")
        c.drawString(RIGHT - 144, TOP - 14 * i, value)

    y = TOP - 100
    c.setFont("Times-Bold", 11)
    c.drawString(LEFT, y, "Items shipped")
    y = _table(
        c,
        LEFT,
        y - 6,
        [30, 196, 70, 70, 50, 88],
        [
            ["Line", "Description", "Grade", "Gauge", "Qty", "Weight (lb)"],
            [
                "1",
                cert.description,
                cert.grade,
                f"{cert.gauge} ga",
                f"{cert.sheets} sh",
                f"{cert.weight_lb:,.0f}",
            ],
        ],
        font="Times-Roman",
    )
    c.setFont("Times-Roman", 9)
    c.drawString(
        LEFT, y - 12, f"Specification: {cert.specification}. Size: {_size(cert)}"
    )

    y -= 40
    c.setFont("Times-Bold", 11)
    c.drawString(LEFT, y, "Chemistry (%)")
    elements, values = _chemistry_rows(cert)
    y = _table(
        c,
        LEFT,
        y - 6,
        [70] + [50] * len(elements),
        [["Heat", *elements], [cert.heat_num, *values]],
        font="Times-Roman",
    )

    y -= 24
    c.setFont("Times-Bold", 11)
    c.drawString(LEFT, y, "Mechanical tests")
    y = _table(
        c,
        LEFT,
        y - 6,
        [70, 120, 120, 120],
        [
            ["Heat", "Yield (ksi)", "Tensile (ksi)", "Elong. % (2 in)"],
            [
                cert.heat_num,
                f"{cert.yield_ksi:.1f}",
                f"{cert.tensile_ksi:.1f}",
                f"{cert.elongation_pct:.0f}",
            ],
        ],
        font="Times-Roman",
    )
    c.setFont("Times-Italic", 9)
    c.drawString(
        LEFT, y - 30, "Results as reported by the producing mill. Certified true copy."
    )


def _draw_scan_form(c: Canvas, cert: Certificate) -> None:
    """Cobalt Creek Alloys: a boxed form, printed and scanned before it is sent."""
    c.setFont("Courier-Bold", 16)
    c.drawString(LEFT, TOP, "COBALT CREEK ALLOYS")
    c.setFont("Courier", 10)
    c.drawString(LEFT, TOP - 14, "Stainless & aluminum sheet")
    c.setFont("Courier-Bold", 12)
    c.drawString(LEFT, TOP - 44, "CERTIFICATE OF CONFORMANCE AND TEST REPORT")
    c.setFont("Courier", 10)
    boxes = [
        ("CERT NO.", cert.certificate_num),
        ("DATE", f"{cert.certificate_date:%Y.%m.%d}"),
        ("CUSTOMER", "CRESTLINE SUPPLY / PLANT 10"),
        ("CUST PO", cert.po_num),
        ("HEAT/LOT NO.", cert.heat_num),
        ("MATERIAL", f"{cert.grade} - {cert.specification}"),
        ("SIZE", _size(cert).upper()),
        ("QTY / WEIGHT", f"{cert.sheets} SHEETS / {cert.weight_lb:,.0f} LB"),
    ]
    y = TOP - 60
    for label, value in boxes:
        c.rect(LEFT, y - 20, 504, 20)
        c.drawString(LEFT + 6, y - 14, label)
        c.drawString(LEFT + 140, y - 14, value)
        y -= 20

    y -= 24
    c.setFont("Courier-Bold", 10)
    c.drawString(LEFT, y, "CHEMICAL COMPOSITION, WT %")
    rows = _chemistry_rows(cert)
    y = _table(c, LEFT, y - 6, [56] * len(rows[0]), rows, font="Courier")

    y -= 24
    c.setFont("Courier-Bold", 10)
    c.drawString(LEFT, y, "MECHANICAL PROPERTIES")
    mpa = 6.894757
    y = _table(
        c,
        LEFT,
        y - 6,
        [168, 168, 168],
        [
            ["YIELD", "TENSILE", "ELONGATION 2 IN"],
            [
                f"{cert.yield_ksi:.1f} KSI ({cert.yield_ksi * mpa:.0f} MPA)",
                f"{cert.tensile_ksi:.1f} KSI ({cert.tensile_ksi * mpa:.0f} MPA)",
                f"{cert.elongation_pct:.0f} %",
            ],
        ],
        font="Courier",
    )
    c.setFont("Courier", 9)
    c.drawString(LEFT, y - 30, "MATERIAL CONFORMS TO THE SPECIFICATION ABOVE.")
    c.drawString(LEFT, y - 60, "SIGNED: ____________________  QUALITY DEPT.")
