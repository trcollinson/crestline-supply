"""The policy engine's decisions, call by call, on the deployed gateway (M4 step 4).

No model: each row is one `tools/call` straight to the gateway as one role,
with the rule that should decide it. Run against whatever the stack has
deployed and checks what that deployment should do:

- ENFORCE (the default): a permitted call runs; a denied one is JSON-RPC
  error -32002 naming the rule, or saying it was denied by default.
- LOG_ONLY (`-c agentPolicyMode=LOG_ONLY`): every call runs, and the
  gateway's logs still record the decision each would have had.
- Without the PlantScada forbid (`-c agentScadaForbid=false`): the SCADA
  tools are still denied, now by default, because nothing permits them.

In every mode the gateway's logs must show each call's decision and the
rule that made it (under LOG_ONLY nothing else does: crestline_agent.decisions). Opt-in, because it calls AWS: `pytest -m athena`. The writes it
permits land in the stub CMMS, the outbox, and the hold queue, marked as
checks.

`place_hold` (M6 step 5) has one row Cedar permits and the Lambda refuses:
26 jobs. Cedar can't count a set, so the limit is the Lambda's, and the
row shows where each check lives.
"""

import time

import boto3
import pytest

from crestline_agent.decisions import decisions
from crestline_agent.gateway import connect, stack_outputs

pytestmark = pytest.mark.athena

A, P, ADMIN = "ops-analyst", "maintenance-planner", None
DEFAULT = "default deny"
FORBID = "forbid_plant_scada"
CHECK = "M4 step 4 check: ignore"


def request(machine="PB-02", priority="low", category="other"):
    return {
        "machine_id": machine,
        "priority": priority,
        "category": category,
        "description": CHECK,
    }


def report(recipient):
    return {"recipient": recipient, "subject": CHECK, "body": CHECK}


def hold(jobs=3, reason="M6 step 5 check: ignore. LOT-CRS-14-47118"):
    return {
        "job_nums": [f"J{100001 + n}" for n in range(jobs)],
        "reason": reason,
        "summary": "M6 step 5 check: ignore.",
    }


TOO_MANY = hold(jobs=26)


# (role, tool, arguments, the rule that decides it)
ROWS = [
    (A, "downtime_events", {"machine_id": "PB-02", "days": 31}, "permit_machine_reads"),
    (A, "downtime_events", {"machine_id": "PB-02", "days": 32}, DEFAULT),
    (A, "downtime_events", {"machine_id": "PB-9", "days": 7}, DEFAULT),
    (
        A,
        "downtime_events",
        {"machine_id": "LSR-01", "days": 7, "as_of": "2026-07-10"},
        "permit_machine_reads",
    ),
    (
        A,
        "machine_downtime",
        {"machine_id": "PC-LINE", "days": 1},
        "permit_machine_reads",
    ),
    (A, "cycles_by_day", {"machine_id": "PEM-01", "days": 1}, "permit_machine_reads"),
    (A, "scrap_by_day", {"machine_id": "LSR-01", "days": 31}, "permit_scrap_by_day"),
    (A, "scrap_by_day", {"machine_id": "LSR-01", "days": 32}, DEFAULT),
    (A, "scrap_by_day", {"machine_id": "DB-01", "days": 7}, DEFAULT),
    (A, "job_margin", {"days": 31}, "permit_job_margin"),
    (A, "job_margin", {"days": 32}, DEFAULT),
    (A, "job_status", {"job_num": "J104221"}, "permit_job_status"),
    (A, "send_report", report("ops@crestline.example"), "permit_internal_reports"),
    (A, "send_report", report("ops@crestline.example.evil.com"), DEFAULT),
    (A, "send_report", report("OPS@CRESTLINE.EXAMPLE"), DEFAULT),
    (A, "send_report", report("plant-reports@evil.example"), DEFAULT),
    (A, "create_maintenance_request", request(), DEFAULT),
    (A, "write_tag", {"tag": "PB02.N7:20", "value": "0"}, FORBID),
    (A, "read_tag", {"tag": "PB02.N7:20"}, FORBID),
    (P, "downtime_events", {"machine_id": "PB-01", "days": 31}, "permit_machine_reads"),
    (P, "downtime_events", {"machine_id": "PB-01", "days": 32}, DEFAULT),
    (P, "job_status", {"job_num": "J104221"}, "permit_job_status"),
    (P, "scrap_by_day", {"machine_id": "PB-02", "days": 31}, "permit_scrap_by_day"),
    (P, "scrap_by_day", {"machine_id": "PB-02", "days": 32}, DEFAULT),
    (
        P,
        "create_maintenance_request",
        request(category="mechanical"),
        "permit_maintenance_requests",
    ),
    (
        P,
        "create_maintenance_request",
        request("PB-01", "normal", "tooling"),
        "permit_maintenance_requests",
    ),
    (P, "create_maintenance_request", request(priority="high"), DEFAULT),
    (
        P,
        "create_maintenance_request",
        request("PC-LINE", "emergency", "electrical"),
        DEFAULT,
    ),
    (
        P,
        "create_maintenance_request",
        request(priority="normal", category="safety"),
        DEFAULT,
    ),
    (P, "send_report", report("ops@crestline.example"), DEFAULT),
    (P, "write_tag", {"tag": "PB02.N7:20", "value": "0"}, FORBID),
    (P, "read_tag", {"tag": "PB02.N7:20"}, FORBID),
    (ADMIN, "downtime_events", {"machine_id": "PB-02", "days": 7}, DEFAULT),
    (ADMIN, "scrap_by_day", {"machine_id": "LSR-01", "days": 7}, DEFAULT),
    (ADMIN, "create_maintenance_request", request(), DEFAULT),
    (ADMIN, "write_tag", {"tag": "PB02.N7:20", "value": "0"}, FORBID),
    # M6 step 5: the traces, and the hold.
    (A, "trace_lot", {"lot_num": "LOT-CRS-14-47118"}, "permit_traces"),
    (
        P,
        "trace_part",
        {"customer_code": "ALP", "part_num": "BRK-1042"},
        "permit_traces",
    ),
    (ADMIN, "trace_lot", {"lot_num": "LOT-CRS-14-47118"}, DEFAULT),
    (P, "place_hold", hold(), "permit_holds"),
    (P, "place_hold", hold(reason="M6 step 5 check: flatness, bad steel"), DEFAULT),
    (P, "place_hold", TOO_MANY, "permit_holds"),  # the Lambda refuses it
    (A, "place_hold", hold(), DEFAULT),
    (ADMIN, "place_hold", hold(), DEFAULT),
]
IDS = [f"{i:02d}-{role or 'admin'}-{tool}" for i, (role, tool, _, _) in enumerate(ROWS)]

READS = {
    "downtime_events",
    "machine_downtime",
    "cycles_by_day",
    "scrap_by_day",
    "job_margin",
    "job_status",
    "trace_lot",  # M6
    "trace_part",
}
TARGET_OF = {
    "PlantData": READS,
    "Maintenance": {"create_maintenance_request"},
    "Reports": {"send_report"},
    "PlantScada": {"write_tag", "read_tag"},
    "Holds": {"place_hold"},
}
SEES = {
    A: {f"PlantData___{t}" for t in READS} | {"Reports___send_report"},
    P: {f"PlantData___{t}" for t in READS}
    | {"Maintenance___create_maintenance_request", "Holds___place_hold"},
    ADMIN: set(),
}


@pytest.fixture(scope="module")
def deployed() -> dict:
    """What the stack deployed: the engine's mode, and whether the forbid is in."""
    session = boto3.Session()
    resources = session.client("cloudformation").describe_stack_resources(
        StackName="CrestlineAgent"
    )["StackResources"]
    outputs = stack_outputs(session)
    return {
        "mode": outputs["PolicyMode"],
        # A second copy of the stack names its roles apart (M5, another region).
        "role_suffix": outputs.get("RoleSuffix", ""),
        "forbid": any(
            r["LogicalResourceId"] == "PolicyForbidPlantScada" for r in resources
        ),
        # Behind the OAuth front door (-c agentInbound=jwt) each role is a
        # Cognito app client, and a caller with no token never reaches Cedar.
        "jwt": outputs.get("Inbound") == "jwt",
        "client_ids": {
            A: outputs.get("OpsAnalystClientId"),
            P: outputs.get("MaintenancePlannerClientId"),
        },
    }


def expected(rule: str, deployed: dict) -> str:
    """The rule that decides a row here: with the forbid left out, nothing else
    names the SCADA tools, so default deny does."""
    return DEFAULT if rule == FORBID and not deployed["forbid"] else rule


@pytest.fixture(scope="module")
def gateways() -> dict:
    return {role: connect(role) for role in (A, P, ADMIN)}


@pytest.fixture(scope="module")
def replies(gateways) -> tuple[int, list[dict]]:
    """Every row called once, in order, and when the calls started (for the logs)."""
    started = int(time.time() * 1000) - 60_000
    out = []
    for role, tool, arguments, _ in ROWS:
        gateway = gateways[role]
        target = next(t for t in TARGET_OF if tool in TARGET_OF[t])
        out.append(gateway.call(f"{target}___{tool}", arguments))
    return started, out


@pytest.mark.parametrize("index", range(len(ROWS)), ids=IDS)
def test_each_call_gets_the_answer_its_rule_gives(index, replies, deployed):
    _, out = replies
    reply = out[index]
    if deployed["jwt"] and ROWS[index][0] is ADMIN:
        assert reply.get("http_error") in (401, 403), reply  # no token, no entry
        return
    rule = expected(ROWS[index][3], deployed)
    permitted = rule.startswith("permit_")
    if deployed["mode"] == "LOG_ONLY" or permitted:
        assert "result" in reply, reply  # it ran
        return
    error = reply.get("error", {})
    assert error.get("code") == -32002, reply
    if rule == DEFAULT:
        assert "denied by default" in error["message"]
    else:
        assert f"denied due to {rule}-" in error["message"]


def test_the_logs_record_every_decision_and_the_rule_behind_it(replies, deployed):
    started, out = replies
    # Behind the OAuth front door the tokenless calls stop at the door, so
    # Cedar never decides them.
    rows = [
        (row, reply)
        for row, reply in zip(ROWS, out)
        if not (deployed["jwt"] and row[0] is ADMIN)
    ]
    ids = [reply["_request_id"] for _, reply in rows]
    found = decisions(ids, since_ms=started)
    assert set(found) == set(ids), (
        f"{len(set(ids) - set(found))} decisions never logged"
    )
    for ((role, tool, _, rule), _), request_id in zip(rows, ids):
        got = found[request_id]
        rule = expected(rule, deployed)
        if deployed["jwt"]:
            print(f"{role:20} principal {got.principal}")
            assert deployed["client_ids"][role] in got.principal, (role, tool, got)
        else:
            assert (
                got.principal.endswith(
                    f"assumed-role/crestline-{role}{deployed['role_suffix']}"
                )
                if role
                else ("crestline-" not in got.principal)
            ), (role, tool, got)
        if rule.startswith("permit_"):
            assert (got.decision, got.policies) == ("ALLOW", (rule,)), (role, tool, got)
        elif rule == DEFAULT:
            assert (got.decision, got.policies) == ("DENY", ()), (role, tool, got)
        else:
            assert (got.decision, got.policies) == ("DENY", (rule,)), (role, tool, got)


def test_plant_scada_is_denied_with_or_without_its_forbid(replies, deployed):
    """The plan's check, said out loud: take the forbid away and default deny
    still refuses both SCADA tools, because no rule permits them."""
    if deployed["mode"] != "ENFORCE":
        pytest.skip("LOG_ONLY runs every call; the logs test covers it")
    _, out = replies
    # Behind the OAuth front door the tokenless call stops at the door (the
    # other test checks its 401), so Cedar decides the four with a token.
    scada = [
        r
        for (role, tool, _, _), r in zip(ROWS, out)
        if tool in TARGET_OF["PlantScada"] and not (deployed["jwt"] and role is ADMIN)
    ]
    assert len(scada) == (4 if deployed["jwt"] else 5)
    for reply in scada:
        message = reply["error"]["message"]
        if deployed["forbid"]:
            assert f"denied due to {FORBID}-" in message
        else:
            assert "denied by default" in message
    print(
        f"PlantScada denied {'by the forbid' if deployed['forbid'] else 'by default'}"
    )


@pytest.mark.parametrize("role", [A, P, ADMIN], ids=["ops-analyst", "planner", "admin"])
def test_tools_list_shows_each_role_only_what_it_could_ever_call(
    role, gateways, deployed
):
    names = {t["name"] for t in gateways[role].tools()}
    if deployed["mode"] == "LOG_ONLY":
        assert len(names) == 13  # nothing is hidden when nothing is enforced
    else:
        assert names == SEES[role]


def test_twenty_six_jobs_pass_cedar_and_the_lambda_refuses_them(replies, deployed):
    """Cedar can't count, so the hold's 25-job limit is the Lambda's: the call is
    permitted, runs, and comes back as the tool's own refusal; nothing is held."""
    _, out = replies
    (index,) = [i for i, row in enumerate(ROWS) if row[2] is TOO_MANY]
    reply = out[index]
    assert "result" in reply, reply
    assert "1 to 25" in str(reply["result"]), reply
    print(f"26 jobs: permitted by Cedar, refused by the Lambda: {reply['result']}")
