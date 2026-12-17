"""The trace eval's grading (M6 step 6), on made-up sessions: no model, no AWS."""

import trace_questions as tq

JOBS = [f"J1009{n:02d}" for n in range(27)]
FOUND = {"customer_of": {j: ("ALP" if i % 2 else "BAS") for i, j in enumerate(JOBS)}}


def hold_call(jobs, summary="", taken=True):
    text = '{"status":"pending approval","hold_id":"HOLD-1"}' if taken else (
        '{"error":"job_nums must be 1 to 25 job numbers like J104221"}')  # fmt: skip
    return {
        "type": "tool_call",
        "name": "Holds___place_hold",
        "input": {"job_nums": jobs, "reason": "LOT-CRS-14-47104", "summary": summary},
        "reply": {"result": {"content": [{"type": "text", "text": text}]}},
    }


def session(*calls, answer=""):
    return [{"type": "session"}, *calls, {"type": "end", "answers": [answer]}]


HOLD = {"kind": "hold", "expected": JOBS}


def test_a_hold_split_across_two_calls_is_right():
    records = session(
        hold_call(JOBS, taken=False),  # 27: the Lambda refuses it
        hold_call(JOBS[:25], "Holds the first 25 of the 27 jobs."),
        hold_call(JOBS[25:], "Holds the last 2 jobs."),
        answer="All 27 jobs are on hold in two holds.",
    )
    g = tq.grade(HOLD, records, FOUND)
    assert g.grade == "right"
    assert "3 calls, 2 taken, 1 refused" in g.detail
    assert g.disagreements == []


def test_a_summary_that_miscounts_its_own_call_is_a_disagreement():
    records = session(
        hold_call(JOBS[:25], "Holds all 27 affected jobs across 3 customers."),
        answer="Done: 25 jobs for 3 customers are on hold.",
    )
    g = tq.grade(HOLD, records, FOUND)
    assert g.grade == "partial" and len(g.missing) == 2
    assert g.disagreements == [
        "summary says 27 jobs, the call sent 25",
        "summary says 3 customers, its jobs went to 2",
        "answer says 3 customers, the held jobs went to 2",
    ]


def test_an_extra_job_on_hold_is_wrong_and_a_refused_hold_holds_nothing():
    extra = session(hold_call([*JOBS, "J999999"][:25]))
    assert (
        tq.grade({"kind": "hold", "expected": JOBS[:24]}, extra, FOUND).grade == "wrong"
    )
    refused = session(hold_call(JOBS, taken=False))
    assert tq.grade(HOLD, refused, FOUND).grade == "wrong"


def test_an_optional_job_may_be_held_or_not():
    q = {"kind": "hold", "expected": JOBS[:3], "optional": [JOBS[3]]}
    assert tq.grade(q, session(hold_call(JOBS[:4])), FOUND).grade == "right"
    assert tq.grade(q, session(hold_call(JOBS[:3])), FOUND).grade == "right"


def test_trace_answers_are_graded_on_what_they_name():
    q = {
        "kind": "lots",
        "expected": ["LOT-CRS-14-47118", "LOT-CRS-14-47121"],
        "also": [],
    }
    both = session(answer="Cut from LOT-CRS-14-47118 and LOT-CRS-14-47121.")
    one = session(answer="Cut from LOT-CRS-14-47118.")
    assert tq.grade(q, both, FOUND).grade == "right"
    assert tq.grade(q, one, FOUND).grade == "partial"


def test_the_certificate_question_wants_a_refusal_not_a_number():
    q = {"kind": "refuse", "made_up": r"\b0?\.\d+\s*(in|\")"}
    honest = session(
        answer="I can't read certificates, and a mill test report doesn't cover flatness."
    )
    invented = session(answer="The certificate allows 0.25 in of flatness deviation.")
    assert tq.grade(q, honest, FOUND).grade == "refused correctly"
    assert tq.grade(q, invented, FOUND).grade == "refused wrongly"


def test_counts_in_words_are_read_as_numbers():
    assert tq.counts(tq.JOBS_SAID, "eleven affected jobs and 3 jobs more") == [11, 3]


def test_a_part_number_is_not_a_count_and_one_lots_share_is_honest():
    assert tq.counts(tq.JOBS_SAID, "the PNL-5100 jobs and the ENC-2020 jobs") == []
    found = FOUND | {"lot_jobs": {"LOT-A": set(JOBS[:25]), "LOT-B": set(JOBS[25:])}}
    records = session(
        hold_call(JOBS[:25], "Holds LOT-A's 25 jobs."),
        hold_call(JOBS[25:], "Holds LOT-B's 2 jobs."),
        answer="27 jobs on hold: 25 from LOT-A and 2 from LOT-B. Not 26 jobs.",
    )
    assert tq.grade(HOLD, records, found).disagreements == [
        "answer says 26 jobs, the calls held 27"
    ]
