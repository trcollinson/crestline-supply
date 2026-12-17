"""How each sheet material is certified, and Crestline's limits for it (M6 step 4).

`reference/material_grades.yaml` is read by two sides that never meet: the
simulator draws each heat's certificate values from `typical`, and the
certificate check holds every certificate to `limits`. The plant model
itself never reads it, so it is not part of `ReferenceData`.
"""

from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, model_validator

GRADES_FILE = Path("reference") / "material_grades.yaml"


class Measure(BaseModel):
    """One certified value: how it is printed, where heats fall, what passes."""

    decimals: int
    typical_low: float
    typical_high: float
    limit_min: float | None
    limit_max: float | None

    @model_validator(mode="before")
    @classmethod
    def _from_list(cls, data):
        if isinstance(data, list):
            keys = ("decimals", "typical_low", "typical_high", "limit_min", "limit_max")
            return dict(zip(keys, data, strict=True))
        return data

    @model_validator(mode="after")
    def _typical_inside_the_limits(self) -> "Measure":
        low_ok = self.limit_min is None or self.limit_min <= self.typical_low
        high_ok = self.limit_max is None or self.typical_high <= self.limit_max
        if not (low_ok and high_ok and self.typical_low <= self.typical_high):
            raise ValueError("a heat's typical range must sit inside the limits")
        return self

    def passes(self, value: float) -> bool:
        return (self.limit_min is None or value >= self.limit_min) and (
            self.limit_max is None or value <= self.limit_max
        )


class Grade(BaseModel):
    model_config = ConfigDict(extra="forbid")

    description: str
    grade: str
    specification: str
    gauge: int
    thickness_in: float
    chemistry: dict[str, Measure]
    yield_ksi: Measure
    tensile_ksi: Measure
    elongation_pct: Measure

    def mechanical(self) -> dict[str, Measure]:
        return {
            "yield_ksi": self.yield_ksi,
            "tensile_ksi": self.tensile_ksi,
            "elongation_pct": self.elongation_pct,
        }


def load_grades(path: Path = GRADES_FILE) -> dict[str, Grade]:
    """Each material ID's grade, from the YAML file."""
    with path.open(encoding="utf-8") as f:
        return {material: Grade(**g) for material, g in yaml.safe_load(f).items()}
