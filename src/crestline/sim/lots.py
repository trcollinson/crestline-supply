"""Material lots: sheet stock received in lots and cut first in, first out (spec §2.2).

Steel arrives in lots of 2,000 to 6,000 lb, each with a supplier and a heat
number, and the laser cuts from the oldest open lot of the material, so a
job can span two lots. What a lot gives up is whole sheets, not piece
weight: the laser nests a program's pieces onto a sheet, starts a fresh one
when the program changes, and another when the next piece would take the
sheet past 70% (the rule behind LSR-01's `SheetCount`, in
`systems/machines/laser.py`). The skeleton left behind goes to the scrap
bin, so a lot empties well before its jobs' piece weight says it should.

Receiving: the buyer reviews stock every working morning at 07:00. When what
is on hand plus on order is under the material's reorder point, they order a
lot from a service center, which delivers 1 to 3 working days later during
1st shift; the dock tags it with the next lot number. A heat makes more
steel than one lot, so a supplier's next lot of a material often comes from
the same heat as its last (sibling lots).

Everything here draws on its own RNG stream (`lots`), and the plant model
only tells it when the laser loads a program and cuts a piece, so adding
lots changes nothing else the simulation does.
"""

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta

from crestline.reference import ReferenceData
from crestline.reference.models import Part
from crestline.rng import make_rng

from .clock import PLANT_TZ
from .records import LotRecord, MaterialConsumptionRecord

LASER_WORK_CENTER = "LASER"
NEST_UTILIZATION = 0.7  # the share of a sheet that comes out as parts (laser.py)
LOT_LB = (2000, 6000)
LEAD_WORKING_DAYS = (1, 3)
REVIEW_AT = time(7, 0)
RECEIVING_HOURS = (time(7, 30), time(14, 0))
SAME_HEAT_CHANCE = 0.5
FIRST_LOT_SEQ = (40_000, 48_000)  # the dock's tags had reached here by the window
FIRST_PO_SEQ = (71_000, 78_000)

# Reorder points (lb on hand plus on order): eight working days of the
# material's average sheet use (CRS-14 about 1,800 lb a day, CRS-16 1,100,
# SS-304-16 1,400, AL-5052-12 600). A lot ordered at one morning's review can
# take until the fourth to arrive, and one big job can take several days'
# worth; M6 step 0 swept 5 to 10 days, and eight was the least that never
# left the rack empty.
REORDER_POINT_LB = {
    "CRS-14": 14_400,
    "CRS-16": 8_800,
    "SS-304-16": 11_200,
    "AL-5052-12": 4_800,
}


def _six_digits(rng) -> str:
    return f"{rng.randint(100000, 999999)}"


def _year_letter_four(rng) -> str:
    return f"26{rng.choice('ABCDEFGHJK')}{rng.randint(1000, 9999)}"


def _h_five(rng) -> str:
    return f"H{rng.randint(10000, 99999)}"


# Fictional service centers: what each carries, and how the heat numbers on
# its paperwork look (each buys from mills of its own).
SUPPLIERS: dict[str, Callable] = {
    "Talus Steel Supply": _six_digits,
    "Pinyon Metals": _year_letter_four,
    "Cobalt Creek Alloys": _h_five,
}
CARRIED_BY = {
    "CRS-14": ["Talus Steel Supply", "Pinyon Metals"],
    "CRS-16": ["Talus Steel Supply", "Pinyon Metals"],
    "SS-304-16": ["Pinyon Metals", "Cobalt Creek Alloys"],
    "AL-5052-12": ["Cobalt Creek Alloys"],
}


@dataclass
class Lot:
    material_id: str
    supplier: str
    heat_num: str
    po_num: str
    ordered_at: datetime
    received_at: datetime
    sheets: int
    sheet_lb: float
    lot_num: str = ""  # tagged at the dock
    sheets_left: int = field(init=False)

    def __post_init__(self) -> None:
        self.sheets_left = self.sheets


class LotStore:
    """The rack, the buyer, and the dock: every lot, and the oldest-first draw."""

    def __init__(self, reference: ReferenceData, seed: int, first_day: date) -> None:
        self.rng = make_rng(seed, stream="lots")
        self.sheet_lb = {m.material_id: m.sheet_weight_lb for m in reference.materials}
        self.received: list[Lot] = []  # in the order the dock tagged them
        self.on_order: list[Lot] = []
        self.next_lot = self.rng.randint(*FIRST_LOT_SEQ)
        self.next_po = self.rng.randint(*FIRST_PO_SEQ)
        self.last_heat: dict[tuple[str, str], str] = {}
        self.stockouts = 0
        self._reviews = _review_times(first_day)
        self._next_review = next(self._reviews)

        # The rack as the window opens: a part-used lot of each material, and
        # full lots behind it up to the reorder point, received in the days
        # before.
        for material in sorted(self.sheet_lb):
            days_back = 6
            while self._position_lb(material) < REORDER_POINT_LB[material]:
                received = _receiving_time(
                    _working_days_back(first_day, days_back), self.rng
                )
                lot = self._order(material, received - timedelta(days=3), received)
                if days_back == 6:
                    lot.sheets_left = max(
                        1, round(lot.sheets * self.rng.uniform(0.2, 1))
                    )
                days_back -= 1
        self._receive_due(datetime.combine(first_day, time(0), tzinfo=PLANT_TZ))

    def advance(self, now: datetime) -> None:
        """Every review and delivery up to `now`, in the order they happened."""
        while self._next_review <= now:
            self._receive_due(self._next_review)
            self._review(self._next_review)
            self._next_review = next(self._reviews)
        self._receive_due(now)

    def draw_sheet(self, material: str, at: datetime) -> Lot:
        """One sheet from the oldest open lot of `material` in the rack."""
        self.advance(at)
        open_lots = [
            lot
            for lot in self.received
            if lot.material_id == material and lot.sheets_left > 0
        ]
        if not open_lots:
            # The plant model never waits for steel, so take the next lot due
            # early and count it; a test keeps the default backfill at zero.
            self.stockouts += 1
            due = min(
                (lot for lot in self.on_order if lot.material_id == material),
                key=lambda lot: lot.received_at,
            )
            due.received_at = at
            self._tag(due)
            open_lots = [due]
        lot = open_lots[0]
        lot.sheets_left -= 1
        return lot

    def _review(self, at: datetime) -> None:
        """The buyer's 07:00 look at each material: order below the reorder point."""
        day = at.astimezone(PLANT_TZ).date()
        for material in sorted(self.sheet_lb):
            while self._position_lb(material) < REORDER_POINT_LB[material]:
                arrives = _working_days_ahead(day, self.rng.randint(*LEAD_WORKING_DAYS))
                self._order(material, at, _receiving_time(arrives, self.rng))

    def _order(self, material: str, at: datetime, arrives: datetime) -> Lot:
        supplier = self.rng.choice(CARRIED_BY[material])
        key = (supplier, material)
        if key in self.last_heat and self.rng.random() < SAME_HEAT_CHANCE:
            heat = self.last_heat[key]
        else:
            heat = SUPPLIERS[supplier](self.rng)
        self.last_heat[key] = heat
        sheet_lb = self.sheet_lb[material]
        lot = Lot(
            material_id=material,
            supplier=supplier,
            heat_num=heat,
            po_num=f"PO{self.next_po:06d}",
            ordered_at=at.astimezone(UTC),
            received_at=arrives.astimezone(UTC),
            sheets=round(self.rng.uniform(*LOT_LB) / sheet_lb),
            sheet_lb=sheet_lb,
        )
        self.next_po += 1
        self.on_order.append(lot)
        return lot

    def _receive_due(self, now: datetime) -> None:
        for lot in sorted(self.on_order, key=lambda lot: lot.received_at):
            if lot.received_at <= now:
                self._tag(lot)

    def _tag(self, lot: Lot) -> None:
        self.on_order.remove(lot)
        lot.lot_num = f"LOT-{lot.material_id}-{self.next_lot:05d}"
        self.next_lot += 1
        self.received.append(lot)

    def _position_lb(self, material: str) -> float:
        return sum(
            lot.sheets_left * lot.sheet_lb
            for lot in self.received + self.on_order
            if lot.material_id == material
        )


class LaserLots:
    """What the laser cuts from: the plant model calls it at each load and piece."""

    def __init__(self, store: LotStore) -> None:
        self.store = store
        self.loaded: Part | None = None
        self.fresh_sheet = True
        self.on_sheet = 0.0  # weight cut from the sheet in the laser
        self.lot: Lot | None = None
        self._uses: dict[tuple[str, str], MaterialConsumptionRecord] = {}

    def load(self, part: Part) -> None:
        """The laser sets up a job: a new program starts on a fresh sheet."""
        if self.loaded is None or (part.part_id, part.rev) != (
            self.loaded.part_id,
            self.loaded.rev,
        ):
            self.loaded = part
            self.fresh_sheet = True

    def cut(self, job_num: str, at: datetime) -> Lot:
        """One piece of the loaded program, cut at `at`; returns its lot."""
        part = self.loaded
        assert part is not None, "the laser cut before it loaded a program"
        material = part.material_id
        capacity = self.store.sheet_lb[material] * NEST_UTILIZATION
        new_sheet = self.fresh_sheet or self.on_sheet + part.weight_lb > capacity
        if new_sheet:
            self.lot = self.store.draw_sheet(material, at)
            self.fresh_sheet = False
            self.on_sheet = 0.0
        assert self.lot is not None
        self.on_sheet += part.weight_lb

        key = (self.lot.lot_num, job_num)
        use = self._uses.get(key)
        if use is None:
            use = self._uses[key] = MaterialConsumptionRecord(
                lot_num=self.lot.lot_num, job_num=job_num, first_cut_at=at
            )
        use.pieces += 1
        use.piece_lb += part.weight_lb
        use.last_cut_at = at
        if new_sheet:
            use.sheets += 1
            use.sheet_lb += self.lot.sheet_lb
        return self.lot

    def finish(
        self, end: datetime
    ) -> tuple[list[LotRecord], list[MaterialConsumptionRecord]]:
        """Deliveries up to `end`; then every lot and every lot a job was cut from."""
        self.store.advance(end)
        lots = [
            LotRecord(
                lot_num=lot.lot_num,
                material_id=lot.material_id,
                supplier=lot.supplier,
                heat_num=lot.heat_num,
                po_num=lot.po_num,
                ordered_at=lot.ordered_at,
                received_at=lot.received_at,
                sheets=lot.sheets,
                received_lb=lot.sheets * lot.sheet_lb,
                sheets_left=lot.sheets_left,
            )
            for lot in self.store.received
        ]
        for use in self._uses.values():
            use.piece_lb = round(use.piece_lb, 2)
        return lots, list(self._uses.values())


def laser_lots(reference: ReferenceData, seed: int, first_day: date) -> LaserLots:
    return LaserLots(LotStore(reference, seed, first_day))


def _review_times(first_day: date) -> Iterator[datetime]:
    day = first_day
    while True:
        if day.weekday() < 5:
            yield datetime.combine(day, REVIEW_AT, tzinfo=PLANT_TZ).astimezone(UTC)
        day += timedelta(days=1)


def _receiving_time(day: date, rng) -> datetime:
    start, end = (datetime.combine(day, t) for t in RECEIVING_HOURS)
    seconds = rng.randint(0, int((end - start).total_seconds()))
    local = (start + timedelta(seconds=seconds)).replace(tzinfo=PLANT_TZ)
    return local.astimezone(UTC)


def _working_days_ahead(day: date, n: int) -> date:
    while n:
        day += timedelta(days=1)
        if day.weekday() < 5:
            n -= 1
    return day


def _working_days_back(day: date, n: int) -> date:
    while n:
        day -= timedelta(days=1)
        if day.weekday() < 5:
            n -= 1
    return day
