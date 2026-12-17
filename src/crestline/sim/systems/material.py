"""Paper that follows the steel: the dock's receiving log and the job traveler (M6).

Two records of material lots that the plant keeps apart from the ERP, both
derived from the answer key the way the MES files are:

- **The receiving log** (spec §4.4). The dock logs every lot as it comes
  off the truck: purchase order, supplier, material, heat number, the lot
  tag it puts on the bundle, sheets, and the packing list's weight. It is
  exported nightly at 02:15, as the MES files are, with local times and no
  offset. The ERP's `MaterialLots` is keyed in from the same paperwork, but
  the two are separate systems. The clerk types the heat number off the
  supplier's tag, and now and then types it wrong (`receiving.heat_typos`,
  M6 step 4); the ERP is keyed from the same paperwork, so it carries the
  same mistake, and only the supplier's certificate has the heat right.
- **The traveler's lot tags.** The laser operator writes each sheet's lot
  tag on the job's traveler. The ERP gets them when the laser operation's
  completing scan posts (`erp.py`); this module only reads them off.
"""

from datetime import date, datetime
from pathlib import Path

import polars as pl

from crestline.mess import ReceivingMess
from crestline.rng import make_rng

from .mes import LOCAL_TZ, local_text, write_nightly_files

FIRST_RECEIPT_ID = 63_001  # the dock log's own sequence

RECEIVING_FILE_COLUMNS = [
    "receipt_id",
    "received_at",
    "po_num",
    "supplier",
    "material",
    "heat_num",
    "lot_num",
    "sheets",
    "weight_lb",
]


def receiving_records(
    truth: dict[str, pl.DataFrame],
    mess: ReceivingMess | None = None,
    seed: int = 0,
) -> pl.DataFrame:
    """One row per lot received, in the order the dock logged them (UTC times)."""
    lots = truth["truth_lots"].sort("received_at_utc", "lot_num")
    typed = mistyped_heats(lots, mess or ReceivingMess(heat_typos=0), seed)
    lots = lots.with_columns(
        heat_num=pl.col("lot_num").replace_strict(
            typed, default=pl.col("heat_num"), return_dtype=pl.String
        )
    )
    return lots.select(
        receipt_id=pl.int_range(FIRST_RECEIPT_ID, FIRST_RECEIPT_ID + lots.height),
        received_at=pl.col("received_at_utc"),
        po_num="po_num",
        supplier="supplier",
        material=pl.col("material_id"),
        heat_num="heat_num",
        lot_num="lot_num",
        sheets="sheets",
        weight_lb=pl.col("received_lb"),
    )


def mistyped_heats(
    lots: pl.DataFrame, mess: ReceivingMess, seed: int
) -> dict[str, str]:
    """The lots whose heat the clerk typed wrong, and what was typed.

    Drawn on their own stream (`receiving_typo`), so the knob moves nothing
    else; off, nothing is drawn.
    """
    if mess.heat_typos == 0:
        return {}
    rng = make_rng(seed, "receiving_typo")
    picked = rng.sample(sorted(lots["lot_num"]), mess.heat_typos)
    heats = dict(lots.select("lot_num", "heat_num").iter_rows())
    return {lot: _typo(heats[lot], rng) for lot in picked}


def _typo(heat: str, rng) -> str:
    """Two neighbouring characters swapped, or one digit read as another."""
    swaps = [i for i in range(len(heat) - 1) if heat[i] != heat[i + 1]]
    if swaps and rng.random() < 0.5:
        i = rng.choice(swaps)
        return heat[:i] + heat[i + 1] + heat[i] + heat[i + 2 :]
    i = rng.choice([i for i, c in enumerate(heat) if c.isdigit()])
    digit = rng.choice([d for d in "0123456789" if d != heat[i]])
    return heat[:i] + digit + heat[i + 1 :]


def write_receiving_files(
    receipts: pl.DataFrame, last_day: date, extracted_at: datetime, out_dir: Path
) -> dict[Path, int]:
    """`receiving_YYYYMMDD.csv` for every day from the first receipt to `last_day`.

    The lots in the rack when the window opens were received before it, so
    the log starts with the first of them; a day with no receipts gets a
    header, as the MES's quiet days do.
    """
    local = receipts.with_columns(
        closed_on=pl.col("received_at").dt.convert_time_zone(LOCAL_TZ).dt.date(),
        received_at=local_text(pl.col("received_at")),
    )
    first_day = local["closed_on"].min()
    assert isinstance(first_day, date)
    return write_nightly_files(
        local,
        "receiving",
        RECEIVING_FILE_COLUMNS,
        first_day,
        last_day,
        extracted_at,
        out_dir,
    )


def traveler_lot_tags(truth: dict[str, pl.DataFrame]) -> pl.DataFrame:
    """Each job's lots as its traveler lists them: job, lot, pieces cut, first cut first."""
    return (
        truth["truth_material_consumption"]
        .sort("first_cut_at_utc", "lot_num")
        .select("job_num", "lot_num", "pieces")
    )
