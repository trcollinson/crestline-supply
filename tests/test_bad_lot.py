"""The bad lot of steel (M6 step 2, spec §3.5).

Short windows with the lot moved to the first days: the first CRS-14 lot
received in the window is the bad one, and it is cut about a week later.
"""

import math
from collections import defaultdict
from datetime import date
from pathlib import Path

import pytest

from crestline.sim import Scenarios, generate_jobs, load_scenarios, simulate
from crestline.sim.records import ScrapCause, SimulationResult

REPO_ROOT = Path(__file__).resolve().parent.parent
FIRST_DAY = date(2026, 7, 6)  # a Monday
LAST_RELEASE = date(2026, 7, 24)
LAST_DAY = date(2026, 7, 31)
SEED = 42
FLATNESS = ScrapCause.BAD_MATERIAL_FLATNESS
RATE = 0.12


def bad_lot(**settings) -> Scenarios:
    return Scenarios(bad_material_lot={"enabled": True, "start_day": 1, **settings})


def run(reference_data, scenarios: Scenarios, **kwargs) -> SimulationResult:
    jobs = generate_jobs(reference_data, FIRST_DAY, LAST_RELEASE, SEED)
    return simulate(
        reference_data, jobs, FIRST_DAY, LAST_DAY, SEED, scenarios=scenarios, **kwargs
    )


@pytest.fixture(scope="module")
def plain(reference_data) -> SimulationResult:
    return run(reference_data, Scenarios())


@pytest.fixture(scope="module")
def bad(reference_data) -> SimulationResult:
    return run(reference_data, bad_lot())


def the_lot(result: SimulationResult) -> str:
    received = [e for e in result.events if e.event == "lot_received"]
    assert len(received) == 1
    return received[0].detail.split(":")[0]


def pieces_by_lot(result: SimulationResult) -> dict[str, dict[str, list]]:
    """Each piece, by machine group, that came from the bad lot or not.

    Worked out from the answer key alone: a laser piece is from the lot whose
    cut window for its job holds it; pieces keep their order through the job,
    so the brake's k-th piece of a job is the job's k-th good laser piece.
    """
    lot = the_lot(result)
    windows = [
        (u.job_num, u.first_cut_at, u.last_cut_at)
        for u in result.material_consumption
        if u.lot_num == lot
    ]
    out: dict[str, dict[str, list]] = {
        "LASER": {"bad": [], "other": []},
        "BRAKE": {"bad": [], "other": []},
    }
    good_lots: dict[str, list[bool]] = defaultdict(list)
    for c in sorted(
        (c for c in result.cycles if c.machine_id == "LSR-01"), key=lambda c: c.at
    ):
        from_lot = any(j == c.job_num and a <= c.at <= b for j, a, b in windows)
        out["LASER"]["bad" if from_lot else "other"].append(c)
        if c.good:
            good_lots[c.job_num].append(from_lot)
    formed: dict[str, int] = defaultdict(int)
    for c in sorted(
        (c for c in result.cycles if c.machine_id in {"PB-01", "PB-02"}),
        key=lambda c: c.at,
    ):
        k = formed[c.job_num]
        formed[c.job_num] += 1
        lots = good_lots[c.job_num]
        out["BRAKE"]["bad" if k < len(lots) and lots[k] else "other"].append(c)
    return out


def test_off_by_default_and_on_in_m6s_scenarios_file():
    assert Scenarios().bad_material_lot.enabled is False
    assert (
        load_scenarios(REPO_ROOT / "scenarios.yaml").bad_material_lot.enabled is False
    )
    m6 = load_scenarios(REPO_ROOT / "eval" / "scenarios_bad_lot.yaml")
    assert m6.bad_material_lot.enabled is True
    assert m6.bad_material_lot.start_day == 70
    assert m6.laser_nozzle_degradation.enabled is False
    assert m6.pb02_second_shift_setups == Scenarios().pb02_second_shift_setups


def test_switched_off_it_changes_nothing(reference_data, plain):
    off = run(reference_data, Scenarios(bad_material_lot={"enabled": False}))

    assert (off.jobs, off.operations, off.machine_states, off.cycles) == (
        plain.jobs,
        plain.operations,
        plain.machine_states,
        plain.cycles,
    )
    assert (off.lots, off.material_consumption, off.events) == (
        plain.lots,
        plain.material_consumption,
        [],
    )


def test_the_plant_is_the_same_until_the_lots_first_flatness_scrap(plain, bad):
    first = min(c.at for c in bad.cycles if c.scrap_cause == FLATNESS)
    before = [c for c in bad.cycles if c.at < first]

    assert before == [c for c in plain.cycles if c.at < first]
    assert [c for c in plain.cycles if c.scrap_cause == FLATNESS] == []


def test_the_bad_lot_is_the_first_of_its_material_received_from_the_start_day(bad):
    lot = the_lot(bad)
    in_window = sorted(
        (
            r
            for r in bad.lots
            if r.material_id == "CRS-14" and r.received_at.date() >= FIRST_DAY
        ),
        key=lambda r: r.received_at,
    )
    assert lot == in_window[0].lot_num
    assert [e.event for e in bad.events] == [
        "lot_received",
        "first_cut",
        "last_cut",
        "last_formed",
    ]


def test_flatness_scrap_lands_only_on_the_bad_lots_pieces(bad):
    pieces = pieces_by_lot(bad)

    for group in ("LASER", "BRAKE"):
        assert pieces[group]["bad"], group
        assert not any(c.scrap_cause == FLATNESS for c in pieces[group]["other"])
    other = {c.machine_id for c in bad.cycles if c.scrap_cause == FLATNESS} - {
        "LSR-01",
        "PB-01",
        "PB-02",
    }
    assert other == set()


@pytest.mark.parametrize("group", ["LASER", "BRAKE"])
def test_the_realized_rate_is_within_three_standard_deviations(bad, group):
    """Of the lot's pieces the plant judged good, about 12% are scrapped for flatness."""
    pieces = pieces_by_lot(bad)[group]["bad"]
    eligible = [c for c in pieces if c.good or c.scrap_cause == FLATNESS]
    scrapped = sum(c.scrap_cause == FLATNESS for c in eligible)
    n = len(eligible)
    sd = math.sqrt(n * RATE * (1 - RATE))

    assert n > 200
    assert abs(scrapped - n * RATE) <= 3 * sd, (scrapped, n)


def test_a_rate_of_zero_scraps_nothing_but_still_names_the_lot(reference_data, plain):
    zero = run(reference_data, bad_lot(scrap_rate=0))

    assert zero.cycles == plain.cycles
    assert [e.event for e in zero.events][:2] == ["lot_received", "first_cut"]


def test_the_scenario_needs_the_lots(reference_data):
    with pytest.raises(ValueError, match="needs the lots"):
        run(reference_data, bad_lot(), lots=False)
