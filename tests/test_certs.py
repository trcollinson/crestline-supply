"""Reading certificates and checking the readings (M6 step 4), with no model.

A fake Bedrock client answers from the answer key, so a reading can be made
perfect, or wrong in exactly one place, and the check must say so.
"""

import json
from pathlib import Path

import polars as pl
import pytest
from botocore.exceptions import ClientError
from test_backfill import backfill

from crestline.certs import check, extract
from crestline.reference.grades import load_grades

GRADES = load_grades(
    Path(__file__).resolve().parent.parent / "reference" / "material_grades.yaml"
)


@pytest.fixture(scope="module")
def out(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("certs_check_out")
    backfill(out, 35, "2026-08-07")
    return out


@pytest.fixture(scope="module")
def answer(out) -> pl.DataFrame:
    return pl.read_parquet(out / "truth" / "truth_certificates.parquet")


def perfect(row: dict) -> dict:
    """What a perfect reader records from a certificate."""
    return {
        "supplier": row["supplier"],
        "certificate_number": row["certificate_num"],
        "certificate_date": row["certificate_date"].isoformat(),
        "customer_po": row["po_num"],
        "heat_number": row["heat_num"],
        "material_grade": row["grade"],
        "specification": row["specification"],
        "gauge": row["gauge"],
        "thickness_in": row["thickness_in"],
        "sheets": row["sheets"],
        "weight_lb": row["weight_lb"],
        "chemistry": json.loads(row["chemistry"]),
        "yield_ksi": row["yield_ksi"],
        "tensile_ksi": row["tensile_ksi"],
        "elongation_pct": row["elongation_pct"],
    }


def readings(answer: pl.DataFrame) -> dict[str, dict]:
    return {
        r["file"]: perfect(r) for r in answer.filter("delivered").iter_rows(named=True)
    }


def run_check(out: Path, found: dict[str, dict]) -> pl.DataFrame:
    return check.findings_frame(
        check.check(found, check.read_receiving(out), check.read_erp_lots(out), GRADES)
    )


def planted(out: Path, answer: pl.DataFrame) -> tuple[str, str]:
    """The lot whose heat the dock typed wrong, and the lot with no certificate."""
    real = dict(answer.select("lot_num", "heat_num").iter_rows())
    logged = check.read_receiving(out)
    (typo,) = [
        r["lot_num"]
        for r in logged.iter_rows(named=True)
        if r["heat_num"] != real[r["lot_num"]]
    ]
    (missing,) = answer.filter(~pl.col("delivered"))["lot_num"]
    return typo, missing


# --- The check --------------------------------------------------------------------


def test_a_perfect_reading_leaves_only_what_the_plant_got_wrong(out, answer):
    found = run_check(out, readings(answer))
    typo, missing = planted(out, answer)

    assert found.select("lot_num", "kind", "field").sort("lot_num").rows() == sorted(
        [(typo, "disagrees", "heat_number"), (missing, "missing", None)]
    )
    row = found.filter(pl.col("kind") == "disagrees").row(0, named=True)
    assert row["receiving"] == row["erp"] != row["certificate"]  # caught by the check


def test_a_misread_heat_disagrees_with_both_records(out, answer):
    found = readings(answer)
    file = next(iter(found))
    found[file]["heat_number"] = found[file]["heat_number"][::-1]
    rows = run_check(out, found).filter(pl.col("file") == file)
    assert rows.select("kind", "field").rows() == [("disagrees", "heat_number")]


def test_a_misread_number_is_outside_the_limits_or_differs_from_its_siblings(
    out, answer
):
    found = readings(answer)
    file = next(iter(found))
    element = next(iter(found[file]["chemistry"]))
    found[file]["chemistry"][element] *= 100  # a decimal point lost
    found[file]["yield_ksi"] = None  # not read
    rows = run_check(out, found).filter(pl.col("file") == file)
    assert ("outside limits", f"chemistry.{element}") in rows.select(
        "kind", "field"
    ).rows()
    assert ("not read", "yield_ksi") in rows.select("kind", "field").rows()


def test_siblings_that_disagree_are_flagged(out, answer):
    found = readings(answer)
    heats = answer.filter("delivered").group_by("supplier", "heat_num").agg("file")
    pairs = heats.filter(pl.col("file").list.len() > 1)
    if pairs.is_empty():
        pytest.skip("no heat with two certificates in this window")
    first, second = pairs["file"][0][:2]
    found[second]["tensile_ksi"] = found[first]["tensile_ksi"] + 0.1
    rows = run_check(out, found).filter(pl.col("kind") == "siblings differ")
    assert set(rows["file"]) >= {first, second}
    assert set(rows["field"]) == {"tensile_ksi"}


def test_a_certificate_for_no_po_on_record_is_unmatched(out, answer):
    found = readings(answer)
    file = next(iter(found))
    found[file]["customer_po"] = "PO000000"
    kinds = run_check(out, found).filter(pl.col("file") == file)["kind"].to_list()
    assert kinds == ["unmatched"]


# --- Extraction, with a fake Bedrock ----------------------------------------------


class FakeBedrock:
    """Answers each call with a perfect reading of the certificate it was sent."""

    def __init__(self, by_file: dict[str, dict]):
        self.by_file = by_file
        self.fail: set[str] = set()
        self.requests = []

    def converse(self, **request):
        self.requests.append(request)
        file = self.current
        if file in self.fail:
            raise ClientError({"Error": {"Code": "ThrottlingException"}}, "Converse")
        return {
            "output": {
                "message": {
                    "content": [
                        {"toolUse": {"name": extract.TOOL, "input": self.by_file[file]}}
                    ]
                }
            },
            "stopReason": "tool_use",
            "usage": {"inputTokens": 1500, "outputTokens": 300, "totalTokens": 1800},
        }


@pytest.fixture
def fake(answer, monkeypatch):
    bedrock = FakeBedrock(readings(answer))
    real = extract.extract

    def tracking(client, model, inbound, file, mode):
        client.current = file
        return real(client, model, inbound, file, mode)

    monkeypatch.setattr(extract, "extract", tracking)
    return bedrock


def test_the_request_is_temperature_0_with_one_forced_tool(out, answer):
    file = answer.filter("delivered")["file"][0]
    pdf = (out / "certificates" / "inbound" / file).read_bytes()
    image = extract.request("sonnet", pdf, "image")
    document = extract.request("sonnet", pdf, "document")

    for sent in (image, document):
        assert sent["modelId"] == "us.anthropic.claude-sonnet-4-6"
        assert sent["inferenceConfig"]["temperature"] == 0
        assert sent["toolConfig"]["toolChoice"] == {"tool": {"name": extract.TOOL}}
        schema = sent["toolConfig"]["tools"][0]["toolSpec"]["inputSchema"]["json"]
        assert set(schema["required"]) == set(extract.FIELDS)
    pages = image["messages"][0]["content"][:-1]
    assert pages and all(p["image"]["source"]["bytes"][:4] == b"\x89PNG" for p in pages)
    (doc,) = document["messages"][0]["content"][:-1]
    assert doc["document"]["source"]["bytes"] == pdf


def test_a_run_keeps_each_reading_logs_each_call_and_resumes(
    out, answer, fake, tmp_path
):
    copy = tmp_path / "out"
    (copy / "certificates").mkdir(parents=True)
    (copy / "certificates" / "inbound").symlink_to(out / "certificates" / "inbound")
    fake.fail = {answer.filter("delivered")["file"][0]}

    run, done = extract.extract_all(fake, copy, "sonnet", "image")
    delivered = answer.filter("delivered").height
    assert len(done) == delivered
    assert (
        len(check.read_extractions(run)) == delivered - 1
    )  # the failed one isn't kept
    (log,) = (copy / "certificates" / "logs").glob("*.jsonl")
    lines = [json.loads(line) for line in log.read_text().splitlines()]
    assert len(lines) == delivered
    assert sum(line["error"] is not None for line in lines) == 1

    fake.fail = set()
    _, again = extract.extract_all(fake, copy, "sonnet", "image")
    assert len(again) == 1  # only the one that failed
    assert (
        run_check(out, check.read_extractions(run))["kind"].to_list().count("missing")
        == 1
    )


# --- The eval ---------------------------------------------------------------------


def test_the_eval_scores_a_perfect_run_perfect_and_names_each_finding(out, answer):
    import certificates as cert_eval

    found = readings(answer)
    scores = cert_eval.field_scores(found, answer)
    assert scores["right"].all()
    layouts = cert_eval.by_layout(scores)
    assert (layouts["pct"] == 100).all() and set(layouts["layout"]) == {
        "header",
        "table",
        "scan",
    }

    findings = cert_eval.classify(run_check(out, found), scores, answer, out)
    assert sorted(findings["why"]) == [
        "planted: certificate never arrived",
        "planted: heat typed wrong at the dock",
    ]
    assert cert_eval.unflagged(scores, findings).is_empty()


def test_the_eval_calls_a_misread_an_extraction_miss(out, answer):
    import certificates as cert_eval

    found = readings(answer)
    file = next(iter(found))
    found[file]["heat_number"] = "X" + found[file]["heat_number"]
    found[file]["thickness_in"] = 0.0748  # wrong, and nothing to check it against
    scores = cert_eval.field_scores(found, answer)
    findings = cert_eval.classify(run_check(out, found), scores, answer, out)

    mine = findings.filter(pl.col("file") == file)
    assert mine.select("field", "why").rows() == [("heat_number", "extraction miss")]
    assert "unexplained" not in findings["why"].to_list()
    missed = cert_eval.unflagged(scores, findings)
    assert missed.select("file", "field").rows() == [(file, "thickness_in")]
