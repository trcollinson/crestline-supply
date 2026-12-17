"""Read supplier certificates with a model on Amazon Bedrock (M6 step 4).

One Converse call per certificate, temperature 0, and one tool the model
must call (`record_certificate`), whose input schema is the fixed set of
fields: the tool is only there to make the reply structured, it runs
nothing. The model is told to copy what is printed and to leave a field
null rather than guess. Nothing here trusts the reply: `check.py` holds
every field to records the model never saw.

How a page reaches the model is the `mode`:

- `document`: the PDF as a Converse document block, as the API offers it.
- `image`: each page rendered to a PNG (`pypdfium2`), as a person would
  see it. A scanned certificate has no text layer, so this is the mode
  that can read one; `document` is kept to measure the difference.

Each call is logged (`<out>/certificates/logs/`) with the reply, the
tokens, and the time; each reading is kept as JSON under
`<out>/certificates/extracted/<run>/`, one file per certificate.

Data-platform code: it never reads `out/truth/` or imports the simulator.
"""

import io
import json
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pypdfium2 as pdfium
from botocore.exceptions import BotoCoreError, ClientError

from crestline.brief.narrate import bedrock_client, model_id

__all__ = ["bedrock_client", "extract_all", "request"]

TOOL = "record_certificate"
INFERENCE = {"maxTokens": 2048, "temperature": 0}
IMAGE_SCALE = 2  # 144 dpi

SYSTEM_PROMPT = (
    "You read material test certificates that steel and aluminum suppliers "
    "send with each shipment to Crestline Supply, a metal fabrication plant. "
    "Record what the certificate says with the record_certificate tool. Copy "
    "each value exactly as printed. If a field is not on the certificate, or "
    "you cannot read it, record null: never guess, infer, or compute a value. "
    "Write dates as YYYY-MM-DD."
)


def _nullable(kind: str, description: str) -> dict:
    return {"type": [kind, "null"], "description": description}


SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "supplier": _nullable("string", "The company that issued the certificate."),
        "certificate_number": _nullable("string", "The certificate's own number."),
        "certificate_date": _nullable("string", "The certificate's date, YYYY-MM-DD."),
        "customer_po": _nullable("string", "Crestline's purchase order number."),
        "heat_number": _nullable("string", "The heat number, exactly as printed."),
        "material_grade": _nullable(
            "string", "The grade, e.g. CS Type B, 304, 5052-H32, without the spec."
        ),
        "specification": _nullable("string", "The specification, e.g. ASTM A1008."),
        "gauge": _nullable("integer", "The gauge number."),
        "thickness_in": _nullable("number", "The thickness in inches."),
        "sheets": _nullable("integer", "How many sheets were shipped."),
        "weight_lb": _nullable("number", "The shipped weight in pounds."),
        "chemistry": {
            "type": ["object", "null"],
            "description": "Each element's symbol and its weight percent, as printed.",
            "additionalProperties": {"type": "number"},
        },
        "yield_ksi": _nullable("number", "Yield strength in ksi."),
        "tensile_ksi": _nullable("number", "Tensile strength in ksi."),
        "elongation_pct": _nullable("number", "Elongation in percent."),
    },
    "required": [
        "supplier", "certificate_number", "certificate_date", "customer_po",
        "heat_number", "material_grade", "specification", "gauge",
        "thickness_in", "sheets", "weight_lb", "chemistry", "yield_ksi",
        "tensile_ksi", "elongation_pct",
    ],
}  # fmt: skip
FIELDS = list(SCHEMA["properties"])


def page_images(pdf: bytes) -> list[bytes]:
    """Every page as a PNG, as a person would see it."""
    pages = []
    for page in pdfium.PdfDocument(pdf):
        png = io.BytesIO()
        page.render(scale=IMAGE_SCALE).to_pil().save(png, format="PNG")
        pages.append(png.getvalue())
    return pages


def request(model: str, pdf: bytes, mode: str) -> dict:
    """The Converse request for one certificate."""
    if mode == "document":
        pages = [
            {
                "document": {
                    "format": "pdf",
                    "name": "certificate",
                    "source": {"bytes": pdf},
                }
            }
        ]
    elif mode == "image":
        pages = [
            {"image": {"format": "png", "source": {"bytes": png}}}
            for png in page_images(pdf)
        ]
    else:
        raise ValueError(f"mode is document or image, not {mode!r}")
    return {
        "modelId": model_id(model),
        "system": [{"text": SYSTEM_PROMPT}],
        "messages": [
            {
                "role": "user",
                "content": [*pages, {"text": "Record this certificate."}],
            }
        ],
        "toolConfig": {
            "tools": [
                {
                    "toolSpec": {
                        "name": TOOL,
                        "description": "Record the fields of one certificate.",
                        "inputSchema": {"json": SCHEMA},
                    }
                }
            ],
            "toolChoice": {"tool": {"name": TOOL}},
        },
        "inferenceConfig": INFERENCE,
    }


@dataclass
class Reading:
    file: str  # relative to the inbound folder: <supplier>/<name>.pdf
    fields: dict[str, Any] | None  # None if the call failed
    usage: dict[str, int]
    ms: int
    stop_reason: str | None
    error: str | None = None


def extract(bedrock, model: str, inbound: Path, file: str, mode: str) -> Reading:
    """One certificate through the model; a failed call is a reading with no fields."""
    sent = request(model, (inbound / file).read_bytes(), mode)
    started = time.perf_counter()
    try:
        reply = bedrock.converse(**sent)
    except (ClientError, BotoCoreError) as e:  # logged and counted; the run goes on
        ms = round((time.perf_counter() - started) * 1000)
        return Reading(file, None, {}, ms, None, f"{type(e).__name__}: {e}")
    ms = round((time.perf_counter() - started) * 1000)
    uses = [
        block["toolUse"]["input"]
        for block in reply["output"]["message"]["content"]
        if "toolUse" in block
    ]
    usage = {k: v for k, v in reply["usage"].items() if isinstance(v, int)}
    if len(uses) != 1:
        return Reading(file, None, usage, ms, reply["stopReason"], "no tool call")
    return Reading(file, uses[0], usage, ms, reply["stopReason"])


def extract_all(
    bedrock,
    out_dir: Path,
    model: str,
    mode: str,
    only: list[str] | None = None,
) -> tuple[Path, list[Reading]]:
    """Every certificate in `<out>/certificates/inbound/` (or `only`); returns the run's folder.

    A run is named for its model and mode, and resumes: a certificate already
    read in that run is skipped.
    """
    inbound = out_dir / "certificates" / "inbound"
    run = out_dir / "certificates" / "extracted" / f"{model}-{mode}"
    logs = out_dir / "certificates" / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    log = logs / f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{model}-{mode}.jsonl"
    files = only or sorted(str(p.relative_to(inbound)) for p in inbound.glob("*/*.pdf"))
    readings = []
    for file in files:
        target = run / Path(file).with_suffix(".json")
        if target.exists():
            continue
        reading = extract(bedrock, model, inbound, file, mode)
        readings.append(reading)
        with log.open("a", encoding="utf-8") as f:
            f.write(
                json.dumps(
                    {
                        "file": file,
                        "model": model_id(model),
                        "mode": mode,
                        "inference": INFERENCE,
                        "system": SYSTEM_PROMPT,
                        "fields": reading.fields,
                        "usage": reading.usage,
                        "ms": reading.ms,
                        "stop_reason": reading.stop_reason,
                        "error": reading.error,
                    }
                )
                + "\n"
            )
        if reading.fields is not None:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(json.dumps(reading.fields, indent=2), encoding="utf-8")
    return run, readings
