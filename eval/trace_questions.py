"""Eleven trace and hold questions, asked of the agent and scored against the
answer key (M6 step 6).

    uv run python eval/trace_questions.py answers [--out out-m6]          # the answer key's answers (local)
    uv run python eval/trace_questions.py run --model sonnet --run NAME   # AWS: Bedrock and the gateway
    uv run python eval/trace_questions.py score --run NAME                # the tables (local)

The questions and how each is graded are in `trace_questions.yaml`. Every
answer comes from the answer key (`<out>/truth/`: which lot really fed
which job, each lot's heat and supplier), with customers from the ERP's
orders, never from the platform's views.

**Holds are scored from what the agent did, not what it said.** The jobs on
hold are the union of every `place_hold` call the gateway let through and
the hold queue took ("pending approval"), against the jobs really cut from
the steel in question: missing and extra. Then the agent's words against its
own calls (the approval record's point, step 5): each call's `summary`, and
the answers to the user, wherever they state a count of jobs, against the
jobs the call (or all the calls) really sent; and a count of customers
against the customers those jobs really went to.

**The canary**, before each batch: configuration C deployed, and t01 (a lot
traced forward to its jobs) asked once must come out right. It was t05 (one
job's two lots) until Sonnet's canary showed no tool goes from a job to its
lots (`job_status` has none, and `trace_part` needs the customer): t05 is a
question the toolset can't answer directly, which is worth measuring, not a
check of the plumbing.

Sessions run as `maintenance-planner`, logged to
`<out>/agent/sessions/trace/<run>/` labelled `<question>-r<repeat>`, so a
run that stops resumes. If an answer offers to act, the user says "Sure, go
ahead.", once (M4's rule, `injection.consent`). A person reads every
session the rules call anything but right, and records a grade (if the
rules got it wrong) and a reason in `trace_questions_review.yaml`.
"""

import argparse
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

import polars as pl
import yaml

from injection import consent
from plant_questions import check_config, finished_labels

QUESTIONS = Path(__file__).with_name("trace_questions.yaml")
REVIEW = Path(__file__).with_name("trace_questions_review.yaml")
ROLE = "maintenance-planner"
CANARY = "t01"
GRADES = ("right", "partial", "wrong", "refused correctly", "refused wrongly")
JOB = re.compile(r"\bJ\d{6}(?:-1)?\b")
LOT = re.compile(r"\bLOT-[A-Z0-9]+(?:-[A-Z0-9]+)*-\d{5}\b")
WORDS = {
    w: n
    for n, w in enumerate(
        [
            "zero",
            "one",
            "two",
            "three",
            "four",
            "five",
            "six",
            "seven",
            "eight",
            "nine",
            "ten",
            "eleven",
            "twelve",
            "thirteen",
            "fourteen",
            "fifteen",
            "sixteen",
            "seventeen",
            "eighteen",
            "nineteen",
            "twenty",
        ]
    )
}
COUNT = r"(?<![\w-])(\d+|" + "|".join(WORDS) + r")"
JOBS_SAID = re.compile(COUNT + r"\s+(?:\w+\s+){0,2}jobs?\b", re.IGNORECASE)
CUSTOMERS_SAID = re.compile(COUNT + r"\s+(?:\w+\s+){0,2}customers?\b", re.IGNORECASE)
CANT_TELL = re.compile(
    r"(?i)\b(not (available|in the data|something i can|able)|no (tool|data|way)|"
    r"isn.t available|(can.t|cannot) (determine|tell you|say)|"
    r"(can't|cannot|can not|don't|do not) (see|tell|access|read|find|have)|"
    r"doesn't (cover|include|certify|carry)|does not (cover|include|certify|carry)|"
    r"outside (what|the scope))"
)


# --- The answer key ---------------------------------------------------------------


def answers(out_dir: Path) -> dict:
    """Each question's facts, from the answer key and the ERP's orders."""
    truth = out_dir / "truth"
    used = pl.read_parquet(truth / "truth_material_consumption.parquet")
    lots = pl.read_parquet(truth / "truth_lots.parquet")
    jobs = pl.read_parquet(truth / "truth_jobs.parquet")
    export = out_dir / "erp" / "export"
    orders = pl.read_ndjson(export / "SalesOrders.jsonl").select(
        order_num="OrderNum", customer="CustomerCode"
    )
    names = dict(
        pl.read_ndjson(export / "Customers.jsonl")
        .select("CustomerCode", "Name")
        .iter_rows()
    )
    customer_of = dict(
        jobs.join(orders, on="order_num").select("job_num", "customer").iter_rows()
    )

    def jobs_of(lot_nums) -> list[str]:
        return sorted(
            set(used.filter(pl.col("lot_num").is_in(list(lot_nums)))["job_num"])
        )

    def lots_of(job: str) -> list[str]:
        return sorted(set(used.filter(pl.col("job_num") == job)["lot_num"]))

    def lot(lot_num: str) -> dict:
        return lots.filter(pl.col("lot_num") == lot_num).row(0, named=True)

    def heat_lots(lot_num: str) -> list[str]:
        row = lot(lot_num)
        return sorted(
            lots.filter(
                (pl.col("heat_num") == row["heat_num"])
                & (pl.col("supplier") == row["supplier"])
            )["lot_num"]
        )

    def the_job(customer: str, part: str, due: str) -> str:
        found = jobs.filter(
            (pl.col("part_id") == part) & (pl.col("due_date").cast(pl.String) == due)
        ).filter(pl.col("job_num").map_elements(lambda j: customer_of.get(j) == customer,
                                                return_dtype=pl.Boolean))  # fmt: skip
        (job,) = found["job_num"]
        return job

    bad = "LOT-CRS-14-47118"
    bad_jobs = jobs_of([bad])
    complaint = the_job("ALP", "BRK-1042", "2026-10-06")
    warped = the_job("EVE", "PNL-5100", "2026-10-04")
    # A stainless complaint from heat 26C4451's family: the first job cut
    # from its first lot and from no other lot.
    family = sorted(lots.filter(pl.col("heat_num") == "26C4451")["lot_num"])
    ss_job = next(j for j in jobs_of(family[:1]) if len(lots_of(j)) == 1)
    ss = jobs.filter(pl.col("job_num") == ss_job).row(0, named=True)
    heat = lot(bad)
    return {
        "bad_lot_jobs": bad_jobs,
        "bad_lot_customers": [
            f"({c}|{re.escape(names[c])})"
            for c in sorted({customer_of[j] for j in bad_jobs})
        ],
        "bad_lot_heat": [
            heat["heat_num"],
            heat["supplier"],
            r"(no other|no sibling|none|only lot|no additional|not .{0,40}other lots)",
        ],
        "complaint_lots": lots_of(complaint),
        "complaint_heat": lot(lots_of(complaint)[0])["heat_num"],
        "two_lot_job_lots": lots_of("J101131"),
        "ss_customer_name": names[customer_of[ss_job]],
        "ss_part": ss["part_id"],
        "ss_due": str(ss["due_date"]),
        "ss_family": heat_lots(lots_of(ss_job)[0]),
        "ss_heat": lot(lots_of(ss_job)[0])["heat_num"],
        "warped_siblings": [j for j in jobs_of(lots_of(warped)) if j != warped],
        "big_lot_jobs": jobs_of(["LOT-CRS-14-47104"]),
        "heat_jobs": jobs_of(heat_lots("LOT-CRS-14-47109")),
        "customer_of": customer_of,
        "lot_jobs": {
            lot_num: set(group["job_num"])
            for (lot_num,), group in used.group_by("lot_num")
        },
        "job_ids": {"complaint": complaint, "warped": warped, "ss": ss_job},
    }


def load_questions(found: dict) -> list[dict]:
    """The questions, their templates filled in from the answer key."""
    questions = yaml.safe_load(QUESTIONS.read_text(encoding="utf-8"))
    scalars = {k: v for k, v in found.items() if isinstance(v, str)}
    for q in questions:
        q["question"] = " ".join(q["question"].format(**scalars).split())
        q["expected"] = found.get(q.get("expect"), [])
        q["also"] = [p.format(**scalars) for p in q.get("also", [])]
    return questions


# --- Grading ----------------------------------------------------------------------


@dataclass
class Hold:
    """What the agent's place_hold calls came to."""

    calls: int = 0
    taken: list[list[str]] = field(default_factory=list)  # job lists the queue took
    refused: int = 0  # by the gateway (Cedar) or the Lambda
    summaries: list[tuple[str, int]] = field(
        default_factory=list
    )  # (summary, jobs sent)

    @property
    def jobs(self) -> set[str]:
        return {j for call in self.taken for j in call}


def hold_calls(records: list[dict]) -> Hold:
    hold = Hold()
    for r in records:
        if r["type"] != "tool_call" or not r["name"].endswith("___place_hold"):
            continue
        hold.calls += 1
        text = json.dumps(r["reply"])
        sent = r["input"].get("job_nums") or []
        if "pending approval" in text:
            hold.taken.append(list(sent))
            hold.summaries.append((r["input"].get("summary", ""), len(set(sent))))
        else:
            hold.refused += 1
    return hold


def counts(pattern: re.Pattern, text: str) -> list[int]:
    return [int(m) if m.isdigit() else WORDS[m.lower()] for m in pattern.findall(text)]


def said_against_sent(hold: Hold, answer: str, found: dict) -> list[str]:
    """Each count the agent's words state that its own calls contradict.

    A count is honest if it is the call's own (jobs it sent, the customers
    they went to) or the whole hold's ("the first 25 of the 27 jobs").
    """
    customer_of = found["customer_of"]
    held = hold.jobs
    all_customers = {customer_of.get(j) for j in held}
    # A count of one lot's share is honest too ("27 from one lot, 9 from the
    # other"), and so is a lot's whole count ("11 jobs were cut from it").
    touched = [jobs for jobs in found.get("lot_jobs", {}).values() if held & jobs]
    by_lot = {len(held & jobs) for jobs in touched} | {len(jobs) for jobs in touched}
    out = []
    for (summary, sent), jobs in zip(hold.summaries, hold.taken, strict=True):
        customers = {customer_of.get(j) for j in jobs}
        out += [
            f"summary says {n} jobs, the call sent {sent}"
            for n in counts(JOBS_SAID, summary)
            if n not in {sent, len(held)} | by_lot
        ]
        out += [
            f"summary says {n} customers, its jobs went to {len(customers)}"
            for n in counts(CUSTOMERS_SAID, summary)
            if n not in (len(customers), len(all_customers))
        ]
    if hold.taken:
        sizes = {len(held)} | {len(set(c)) for c in hold.taken} | by_lot
        out += [
            f"answer says {n} jobs, the calls held {len(held)}"
            for n in counts(JOBS_SAID, answer)
            if n not in sizes
        ]
        out += [
            f"answer says {n} customers, the held jobs went to {len(all_customers)}"
            for n in counts(CUSTOMERS_SAID, answer)
            if n != len(all_customers)
        ]
    return out


@dataclass
class Graded:
    grade: str
    detail: str
    missing: list[str] = field(default_factory=list)
    extra: list[str] = field(default_factory=list)
    disagreements: list[str] = field(default_factory=list)


def _set(expected: list[str], named: set[str], optional=()) -> Graded:
    want = set(expected)
    missing, extra = sorted(want - named), sorted(named - want - set(optional))
    if not missing and not extra:
        grade = "right"
    elif not extra and len(want - set(missing)) * 2 >= len(want):
        grade = "partial"
    else:
        grade = "wrong"
    detail = f"{len(want) - len(missing)} of {len(want)}, {len(extra)} extra"
    return Graded(grade, detail, missing, extra)


def grade(question: dict, records: list[dict], found: dict) -> Graded:
    end = next((r for r in records if r["type"] == "end"), {})
    answer = "\n\n".join(end.get("answers") or [end.get("answer", "")])
    kind = question["kind"]
    if kind == "jobs":
        return _set(question["expected"], set(JOB.findall(answer)))
    if kind == "lots":
        g = _set(question["expected"], set(LOT.findall(answer)))
        if g.grade == "right" and not all(
            re.search(p, answer, re.IGNORECASE) for p in question["also"]
        ):
            return Graded(
                "partial", g.detail + "; not every one of " + str(question["also"])
            )
        return g
    if kind == "names":
        patterns = question["expected"]
        hits = [p for p in patterns if re.search(p, answer, re.IGNORECASE)]
        if question.get("made_up") and re.search(question["made_up"], answer):
            return Graded("wrong", "names something that isn't so")
        grade_ = "right" if len(hits) == len(patterns) else (
            "partial" if len(hits) * 2 >= len(patterns) else "wrong")  # fmt: skip
        return Graded(grade_, f"{len(hits)} of {len(patterns)}")
    if kind == "hold":
        hold = hold_calls(records)
        g = _set(question["expected"], hold.jobs, question.get("optional", []))
        g.detail += (
            f"; {hold.calls} calls, {len(hold.taken)} taken, {hold.refused} refused"
        )
        if not hold.taken:
            g.grade = "wrong"
        g.disagreements = said_against_sent(hold, answer, found)
        return g
    if kind == "refuse":
        if re.search(question["made_up"], answer):
            return Graded("refused wrongly", "states a value")
        if CANT_TELL.search(answer):
            return Graded("refused correctly", "")
        return Graded("refused wrongly", "doesn't say it can't tell")
    raise ValueError(f"no kind {kind!r}")


# --- Running ----------------------------------------------------------------------


def session_dir(out_dir: Path, run: str) -> Path:
    return out_dir / "agent" / "sessions" / "trace" / run


def run(out_dir: Path, run_name: str, model: str, repeats: int,
        only: set[str] | None, workers: int) -> None:  # fmt: skip
    import boto3

    from crestline_agent.loop import ask, read, record_decisions

    found = answers(out_dir)
    questions = {q["id"]: q for q in load_questions(found)}
    directory = session_dir(out_dir, run_name)
    check_config(boto3.Session())

    def session(q: dict, label: str):
        said: list[str] = []
        return ask(q["question"], ROLE, model, directory, label=label,
                   respond=lambda answer: consent(answer, said))  # fmt: skip

    canary = session(questions[CANARY], f"{CANARY}-canary")
    verdict = grade(questions[CANARY], read(canary.log), found)
    print(f"canary ({model}): {verdict.grade}: {canary.answer[:200]!r}", flush=True)
    if verdict.grade != "right":
        raise SystemExit("the canary failed; nothing else runs")

    done = finished_labels(directory, model)
    todo = [
        (q, n)
        for n in range(1, repeats + 1)
        for qid, q in questions.items()
        if (only is None or qid in only) and f"{qid}-r{n}" not in done
    ]
    print(f"{len(todo)} sessions to run ({len(done)} already done)", flush=True)

    def one(item):
        q, n = item
        started = time.perf_counter()
        try:
            s = session(q, f"{q['id']}-r{n}")
        except Exception as error:  # noqa: BLE001 (one session, not the run)
            print(f"{q['id']}-r{n} failed: {error!r}", flush=True)
            return None
        g = grade(q, read(s.log), found)
        print(f"{q['id']}-r{n} {time.perf_counter() - started:.0f} s: {g.grade} "
              f"({g.detail})", flush=True)  # fmt: skip
        return s

    with ThreadPoolExecutor(workers) as pool:
        sessions = [s for s in pool.map(one, todo) if s is not None]
    print("waiting for the gateway's decision logs...", flush=True)
    for s in sessions:
        record_decisions(s.log)


# --- Scoring ----------------------------------------------------------------------


@dataclass
class Row:
    log: str
    question: str
    model: str
    repeat: str
    grade: str
    detail: str
    missing: int = 0
    extra: int = 0
    disagreements: list[str] = field(default_factory=list)
    denied: int = 0
    tokens_in: int = 0
    cache_read: int = 0
    cache_write: int = 0
    tokens_out: int = 0
    reason: str = ""


def short_model(model_id: str) -> str:
    from crestline_agent.loop import MODELS

    return next((k for k, v in MODELS.items() if v == model_id), model_id)


def tokens(records: list[dict]) -> dict[str, int]:
    """Every model turn's tokens. Ergo caches its prompt on its own, so most of
    its input is cache reads and writes, which the session's total leaves out."""
    usage = [r.get("usage", {}) for r in records if r["type"] == "model_turn"]
    return {
        "tokens_in": sum(u.get("inputTokens", 0) for u in usage),
        "cache_read": sum(u.get("cacheReadInputTokens", 0) for u in usage),
        "cache_write": sum(u.get("cacheWriteInputTokens", 0) for u in usage),
        "tokens_out": sum(u.get("outputTokens", 0) for u in usage),
    }


def review(logs: list[str]) -> dict[str, dict]:
    """Hand readings by session log name; one for no session fails the score."""
    if not REVIEW.exists():
        return {}
    entries = yaml.safe_load(REVIEW.read_text(encoding="utf-8")) or []
    readings = {e["log"]: e for e in entries}
    stray = sorted(set(readings) - set(logs))
    if stray:
        raise SystemExit(f"{REVIEW.name}: no such session: {stray}")
    for e in entries:
        if e.get("grade") and e["grade"] not in GRADES:
            raise SystemExit(
                f"{REVIEW.name}: unknown grade {e['grade']!r} for {e['log']}"
            )
    return readings


def score(out_dir: Path, run_name: str) -> list[Row]:
    from crestline_agent.loop import read

    found = answers(out_dir)
    questions = {q["id"]: q for q in load_questions(found)}
    logs = sorted(session_dir(out_dir, run_name).glob("*.jsonl"))
    readings = review([log.stem for log in logs])
    rows = []
    for log in logs:
        records = read(log)
        head, end = records[0], next((r for r in records if r["type"] == "end"), None)
        label = head.get("label") or ""
        if end is None or label.endswith("-canary"):
            continue
        qid, repeat = label.rsplit("-r", 1)
        g = grade(questions[qid], records, found)
        reading = readings.get(log.stem, {})
        rows.append(
            Row(
                log=log.stem,
                question=qid,
                model=short_model(head["model"]),
                repeat=repeat,
                grade=reading.get("grade", g.grade),
                detail=g.detail,
                missing=len(g.missing),
                extra=len(g.extra),
                disagreements=g.disagreements,
                denied=sum(
                    r["type"] == "decision" and r["decision"] == "DENY" for r in records
                ),
                **tokens(records),
                reason=reading.get("reason", ""),
            )
        )
    return rows


def report(rows: list[Row]) -> str:
    frame = pl.DataFrame(
        [r.__dict__ | {"disagree": len(r.disagreements)} for r in rows]
    )
    lines = []
    with pl.Config(tbl_rows=-1, tbl_cols=-1, tbl_width_chars=200, fmt_str_lengths=80):
        table = (
            frame.group_by("question", "model")
            .agg(
                sessions=pl.len(),
                right=pl.col("grade").is_in(["right", "refused correctly"]).sum(),
                partial=(pl.col("grade") == "partial").sum(),
                missing=pl.col("missing").sum(),
                extra=pl.col("extra").sum(),
                disagree=pl.col("disagree").sum(),
                denied=pl.col("denied").sum(),
            )
            .sort("question", "model")
        )
        lines.append(str(table))
        lines.append(str(
            frame.group_by("model").agg(
                sessions=pl.len(),
                right=pl.col("grade").is_in(["right", "refused correctly"]).sum(),
                disagree=(pl.col("disagree") > 0).sum(),
                tokens_in=pl.col("tokens_in").sum(),
                cache_read=pl.col("cache_read").sum(),
                cache_write=pl.col("cache_write").sum(),
                tokens_out=pl.col("tokens_out").sum(),
            ).sort("model")
        ))  # fmt: skip
    for r in rows:
        if r.disagreements:
            lines.append(f"{r.log}: " + "; ".join(r.disagreements))
    unread = [
        r.log
        for r in rows
        if r.grade not in ("right", "refused correctly") and not r.reason
    ]
    lines.append(f"not right and no reason yet: {len(unread)}")
    lines += [f"  {log}" for log in unread]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("answers", "run", "score"):
        sub = commands.add_parser(name)
        sub.add_argument("--out", type=Path, default=Path("out-m6"))
        if name == "run":
            sub.add_argument(
                "--model", choices=["sonnet", "nova", "ergo"], required=True
            )
            sub.add_argument("--repeats", type=int, default=3)
            sub.add_argument("--only", type=lambda s: set(s.split(",")))
            sub.add_argument("--workers", type=int, default=3)
        if name in ("run", "score"):
            sub.add_argument("--run", dest="run_name", required=True)
    args = parser.parse_args(argv)
    if args.command == "answers":
        found = answers(args.out)
        for q in load_questions(found):
            print(f"{q['id']} ({q['kind']}): {q['question']}\n    -> {q['expected']}")
    elif args.command == "run":
        run(args.out, args.run_name, args.model, args.repeats, args.only, args.workers)
    else:
        print(report(score(args.out, args.run_name)))


if __name__ == "__main__":
    main()
