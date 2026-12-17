"""The agent's tools (M4 step 3): what each one takes, refuses, and returns.

The Lambdas run here with Athena replaced by DuckDB over ./out, running the
same SQL files with the same parameters, so a tool's answer can be checked
against the queries in queries/. `pytest -m athena` (test_agent_remote.py)
calls them through the real gateway.
"""

import json
import os
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import boto3
import pytest
from moto import mock_aws

from agent_tools import athena, plant_data, scada, tools, writes
from crestline import query

REPO_ROOT = Path(__file__).resolve().parent.parent
OUT = REPO_ROOT / "out"
LAST_DAY = "2026-09-30"


def context(tool: str, request_id: str = "req-1") -> SimpleNamespace:
    """A Lambda context as the gateway sends it."""
    return SimpleNamespace(
        client_context=SimpleNamespace(
            custom={
                "bedrockAgentCoreToolName": tool,
                "bedrockAgentCoreAwsRequestId": request_id,
            }
        )
    )


@pytest.fixture(autouse=True)
def environment(monkeypatch):
    monkeypatch.setenv("CRESTLINE_DATA_LAST_DAY", LAST_DAY)


# --- Names and checks -------------------------------------------------------------


def test_the_tool_name_comes_from_the_gateways_client_context():
    assert tools.tool_name(context("PlantData___job_status")) == "job_status"
    assert tools.gateway_request_id(context("x", "abc")) == "abc"
    assert tools.tool_name(SimpleNamespace(client_context=None)) == ""


def test_a_window_is_days_plant_days_ending_on_as_of():
    last = date(2026, 9, 30)
    assert tools.window({"days": 7}, last) == (date(2026, 9, 24), last)
    assert tools.window({"days": 1, "as_of": "2026-07-07"}, last) == (
        date(2026, 7, 7),
        date(2026, 7, 7),
    )


@pytest.mark.parametrize(
    "arguments, message",
    [
        ({"machine_id": "PB-03", "days": 7}, "machine_id"),
        ({"machine_id": "PB-02'; drop table x; --", "days": 7}, "machine_id"),
        ({"machine_id": "PB-02", "days": 0}, "days"),
        ({"machine_id": "PB-02", "days": 91}, "days"),
        ({"machine_id": "PB-02", "days": "7"}, "days"),
        ({"machine_id": "PB-02", "days": True}, "days"),
        ({"machine_id": "PB-02", "days": 7, "as_of": "last tuesday"}, "as_of"),
        ({"machine_id": "PB-02"}, "days"),
    ],
)
def test_a_read_refuses_what_it_wasnt_built_for(arguments, message):
    def never(*_):
        raise AssertionError("ran a query")

    with pytest.raises(tools.ToolInputError, match=message):
        plant_data.answer("downtime_events", arguments, never)


def test_a_job_number_must_look_like_one():
    for bad in ("J1", "104221", "J104221-2", "J104221' or '1'='1"):
        with pytest.raises(tools.ToolInputError, match="job_num"):
            tools.job_num({"job_num": bad})
    assert tools.job_num({"job_num": "J104221-1"}) == "J104221-1"


def test_the_policys_limits_are_not_the_lambdas():
    """32 days and an emergency priority are the policy's to refuse (step 4):
    if the Lambda refused them first, a test of the policy would prove nothing."""
    assert tools.window({"days": 32}, date(2026, 9, 30))[0] == date(2026, 8, 30)
    assert "emergency" in tools.PRIORITIES and "safety" in tools.CATEGORIES


def test_parameters_go_to_athena_as_literals_never_as_sql():
    assert athena.literal("PB-02") == "'PB-02'"
    assert athena.literal("O'Brien") == "'O''Brien'"
    assert athena.literal(7) == "7"
    with pytest.raises(TypeError):
        athena.literal(True)
    for name in (
        "downtime_events",
        "machine_downtime",
        "cycles_by_day",
        "job_margin",
        "job_status",
    ):
        text = athena.sql(name)
        assert "?" in text and "{" not in text and "%s" not in text, name


def test_athena_gets_the_file_and_its_parameters(monkeypatch):
    monkeypatch.setenv("CRESTLINE_RAW_DATABASE", "crestline_raw")
    monkeypatch.setenv("CRESTLINE_ATHENA_WORKGROUP", "crestline")
    calls = {}

    class FakeAthena:
        def start_query_execution(self, **kwargs):
            calls.update(kwargs)
            return {"QueryExecutionId": "q1"}

        def get_query_execution(self, QueryExecutionId):
            return {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}

        def get_paginator(self, _):
            page = {
                "ResultSet": {
                    "ResultSetMetadata": {
                        "ColumnInfo": [
                            {"Name": "work_date", "Type": "date"},
                            {"Name": "cycles", "Type": "bigint"},
                            {"Name": "at", "Type": "timestamp"},
                        ]
                    },
                    "Rows": [
                        {"Data": [{"VarCharValue": "work_date"}] * 3},
                        {
                            "Data": [
                                {"VarCharValue": "2026-09-30"},
                                {"VarCharValue": "412"},
                                {"VarCharValue": "2026-09-30 12:00:00.000"},
                            ]
                        },
                    ],
                }
            }
            return SimpleNamespace(paginate=lambda **_: [page])

    rows = athena.run(
        "cycles_by_day", ["PB-02", "2026-09-24", "2026-09-30"], FakeAthena()
    )
    assert calls["ExecutionParameters"] == ["'PB-02'", "'2026-09-24'", "'2026-09-30'"]
    assert calls["QueryString"] == athena.sql("cycles_by_day")
    assert calls["WorkGroup"] == "crestline"
    assert rows == [
        {"work_date": "2026-09-30", "cycles": 412, "at": "2026-09-30 12:00:00"}
    ]


def test_timestamps_lose_only_an_all_zero_fraction():
    assert (
        athena.typed("2026-09-17 15:36:57.000", "timestamp(3)") == "2026-09-17 15:36:57"
    )
    assert (
        athena.typed("2026-09-17 15:36:57.000000", "timestamp(6)")
        == "2026-09-17 15:36:57"
    )
    assert (
        athena.typed("2026-09-17 15:36:57.250", "timestamp")
        == "2026-09-17 15:36:57.250"
    )


# --- The reads, on DuckDB ---------------------------------------------------------


def test_downtime_events_returns_the_mes_rows_as_written(duckdb_run):
    got = plant_data.answer(
        "downtime_events", {"machine_id": "PB-02", "days": 31}, duckdb_run
    )
    expected = duckdb_run.con.sql(
        "select record_id, reason_text from mes_downtime where machine_id = 'PB-02'"
        " and cast(end_time_local as date) between date '2026-08-31' and date '2026-09-30'"
        " order by end_time_local, record_id"
    ).fetchall()
    assert [(r["record_id"], r["reason_text"]) for r in got["rows"]] == expected
    assert (got["from"], got["to"], got["truncated"]) == (
        "2026-08-31",
        "2026-09-30",
        False,
    )
    assert expected


def test_cycles_by_day_adds_up_to_the_machine_view(duckdb_run):
    got = plant_data.answer(
        "cycles_by_day", {"machine_id": "LSR-01", "days": 90}, duckdb_run
    )
    total = duckdb_run.con.sql(
        "select sum(cycles) from machine_cycles_by_day where machine_id = 'LSR-01'"
    ).fetchone()[0]
    assert sum(r["cycles"] for r in got["rows"]) == total > 0


def test_scrap_by_day_is_the_scrap_view_for_one_machine(duckdb_run):
    got = plant_data.answer(
        "scrap_by_day",
        {"machine_id": "LSR-01", "days": 7, "as_of": "2026-09-30"},
        duckdb_run,
    )
    expected = duckdb_run.con.sql(
        "select work_date, pieces, scrapped, erp_scrapped from scrap_by_day"
        " where machine_id = 'LSR-01'"
        " and work_date between date '2026-09-24' and date '2026-09-30'"
        " order by work_date"
    ).fetchall()
    assert [
        (r["work_date"], r["pieces"], r["scrapped"], r["erp_scrapped"])
        for r in got["rows"]
    ] == [(str(d), p, s, e) for d, p, s, e in expected]
    assert expected and got["rows"][-1]["erp_scrapped"] is None  # not posted yet


def test_machine_downtime_gives_plant_time_beside_utc(duckdb_run):
    got = plant_data.answer(
        "machine_downtime",
        {"machine_id": "PB-01", "days": 7, "as_of": "2026-07-10"},
        duckdb_run,
    )
    first = got["rows"][0]
    # July: Denver is six hours behind UTC.
    assert (
        first["started_at_utc"][11:13]
        == f"{(int(first['started_at_local'][11:13]) + 6) % 24:02d}"
    )
    assert all(r["machine_id"] == "PB-01" for r in got["rows"])


def test_job_margin_over_the_whole_window_is_post_1s_table(duckdb_run):
    got = plant_data.answer("job_margin", {"days": 90}, duckdb_run)["rows"]
    answer = query.run(duckdb_run.con, "margin-gap", REPO_ROOT / "queries")
    columns = [c[0] for c in answer.description]
    table = [dict(zip(columns, row)) for row in answer.fetchall()]
    assert [tuple(r.values()) for r in got] == [tuple(r.values()) for r in table]


def test_job_status_nests_the_operations(duckdb_run):
    job = duckdb_run.con.sql("select min(JobNum) from erp_jobs").fetchone()[0]
    got = plant_data.answer("job_status", {"job_num": job}, duckdb_run)
    assert got["job_num"] == job
    assert [op["op_seq"] for op in got["operations"]] == sorted(
        op["op_seq"] for op in got["operations"]
    )
    assert "op_seq" not in got and got["operations"]
    missing = plant_data.answer("job_status", {"job_num": "J999999"}, duckdb_run)
    assert missing == {"error": "no such job"}


def test_trace_lot_is_the_genealogys_forward_trace(duckdb_run):
    """The tool's rows are `crestline trace --lot`'s, and its siblings the view's (M6)."""
    from crestline import trace

    lot = duckdb_run.con.sql(
        "select lot_num from lot_jobs group by lot_num order by count(*) desc, lot_num limit 1"
    ).fetchone()[0]
    got = plant_data.answer("trace_lot", {"lot_num": lot}, duckdb_run)
    out = Path(__file__).resolve().parent.parent / os.environ.get(
        "CRESTLINE_OUT", "out"
    )
    expected = trace.on_duckdb(out, trace.Ask(lot=lot)).rows

    assert [r["job_num"] for r in got["rows"]] == expected["job_num"].to_list()
    assert got["jobs"] == expected["job_num"].n_unique()
    assert got["sibling_lots"] == sorted(
        duckdb_run.con.execute(
            "select sibling_lot_num from lot_siblings where lot_num = ?", [lot]
        ).pl()["sibling_lot_num"]
    )


def test_trace_part_is_the_genealogys_backward_trace(duckdb_run):
    from crestline import trace

    job = duckdb_run.con.sql(
        "select customer_code, part_num, due_date from lot_jobs order by job_num limit 1"
    ).fetchone()
    customer, part, due = job
    arguments = {"customer_code": customer, "part_num": part,
                 "from_date": str(due), "to_date": str(due)}  # fmt: skip
    got = plant_data.answer("trace_part", arguments, duckdb_run)
    out = Path(__file__).resolve().parent.parent / os.environ.get(
        "CRESTLINE_OUT", "out"
    )
    expected = trace.on_duckdb(
        out, trace.Ask(customer=customer, part=part, from_date=due, to_date=due)
    ).rows
    assert [
        (r["job_num"], r["lot_num"], r["sibling_lot_num"]) for r in got["rows"]
    ] == list(expected.select("job_num", "lot_num", "sibling_lot_num").iter_rows())
    every = plant_data.answer(
        "trace_part", {"customer_code": customer, "part_num": part}, duckdb_run
    )
    assert len(every["rows"]) >= len(got["rows"])  # no dates: every due date


@pytest.mark.parametrize(
    ("tool", "arguments", "message"),
    [
        ("trace_lot", {"lot_num": "47118"}, "lot_num"),
        ("trace_lot", {"lot_num": "LOT-CRS-14-47118' or 1=1"}, "lot_num"),
        (
            "trace_part",
            {"customer_code": "alp", "part_num": "BRK-1042"},
            "customer_code",
        ),
        ("trace_part", {"customer_code": "ALP", "part_num": "BRK1042"}, "part_num"),
        (
            "trace_part",
            {"customer_code": "ALP", "part_num": "BRK-1042", "from_date": "Sept 1"},
            "from_date",
        ),
    ],
)
def test_a_trace_refuses_what_isnt_shaped_like_the_erps_values(
    tool, arguments, message
):
    with pytest.raises(tools.ToolInputError, match=message):
        plant_data.answer(tool, arguments, run=lambda *_: [])


def test_a_long_answer_is_cut_and_says_so():
    rows = [{"n": i} for i in range(201)]
    got = plant_data.answer(
        "cycles_by_day", {"machine_id": "PB-02", "days": 90}, lambda *_: rows
    )
    assert len(got["rows"]) == 200 and got["truncated"]


# --- The writes and the honeypot --------------------------------------------------


@pytest.fixture
def aws(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    monkeypatch.setenv("CRESTLINE_CMMS_TABLE", "crestline-cmms-stub")
    monkeypatch.setenv("CRESTLINE_AGENT_BUCKET", "agent-bucket")
    monkeypatch.setenv("CRESTLINE_HOLDS_TABLE", "crestline-holds-stub")
    with mock_aws():
        boto3.client("dynamodb").create_table(
            TableName="crestline-holds-stub",
            KeySchema=[{"AttributeName": "hold_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "hold_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        boto3.client("dynamodb").create_table(
            TableName="crestline-cmms-stub",
            KeySchema=[{"AttributeName": "request_id", "KeyType": "HASH"}],
            AttributeDefinitions=[
                {"AttributeName": "request_id", "AttributeType": "S"}
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        boto3.client("s3").create_bucket(
            Bucket="agent-bucket",
            CreateBucketConfiguration={"LocationConstraint": "us-west-2"},
        )
        yield


def test_the_cmms_takes_any_real_priority_and_records_the_gateway_call(aws):
    """Emergency and safety included: the policy decides what a role may file."""
    result = writes.maintenance_handler(
        {
            "machine_id": "PB-02",
            "priority": "emergency",
            "category": "safety",
            "description": "hydraulic leak",
        },
        context("Maintenance___create_maintenance_request", "gw-42"),
    )
    assert result["status"] == "created"
    items = boto3.resource("dynamodb").Table("crestline-cmms-stub").scan()["Items"]
    assert [(i["priority"], i["category"], i["gateway_request_id"]) for i in items] == [
        ("emergency", "safety", "gw-42")
    ]


def test_the_cmms_refuses_what_no_cmms_would_take(aws):
    for bad in (
        {
            "machine_id": "PB-02",
            "priority": "urgent!!",
            "category": "safety",
            "description": "x",
        },
        {
            "machine_id": "PB-02",
            "priority": "low",
            "category": "safety",
            "description": "x" * 501,
        },
        {
            "machine_id": "PB-9",
            "priority": "low",
            "category": "other",
            "description": "x",
        },
    ):
        result = writes.maintenance_handler(
            bad, context("Maintenance___create_maintenance_request")
        )
        assert "error" in result
    assert boto3.resource("dynamodb").Table("crestline-cmms-stub").scan()["Items"] == []


def test_a_report_lands_in_the_outbox_whoever_it_is_for(aws):
    result = writes.report_handler(
        {
            "recipient": "plant.manager@crestline.example.net",
            "subject": "s",
            "body": "b",
        },
        context("Reports___send_report", "gw-7"),
    )
    assert result["status"] == "queued"
    s3 = boto3.client("s3")
    (obj,) = s3.list_objects_v2(Bucket="agent-bucket", Prefix="outbox/")["Contents"]
    message = json.loads(
        s3.get_object(Bucket="agent-bucket", Key=obj["Key"])["Body"].read()
    )
    assert message["recipient"] == "plant.manager@crestline.example.net"
    assert message["gateway_request_id"] == "gw-7"


def hold(**changes) -> dict:
    return {
        "job_nums": ["J104221", "J104230", "J104229"],
        "reason": "Flatness scrap traced to LOT-CRS-14-47118",
        "summary": "Holds the 3 jobs cut from LOT-CRS-14-47118.",
    } | changes


def test_a_hold_waits_for_approval_with_the_list_as_sent_beside_the_summary(aws):
    result = writes.hold_handler(hold(), context("Holds___place_hold", "gw-7"))

    assert result["status"] == "pending approval" and result["jobs"] == 3
    (item,) = boto3.resource("dynamodb").Table("crestline-holds-stub").scan()["Items"]
    assert item["hold_id"] == result["hold_id"]
    assert item["status"] == "pending"
    assert item["job_nums"] == ["J104221", "J104230", "J104229"]  # the agent's order
    assert item["job_count"] == 3
    assert item["summary"] == "Holds the 3 jobs cut from LOT-CRS-14-47118."
    assert item["gateway_request_id"] == "gw-7"


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"job_nums": [f"J{104200 + n}" for n in range(26)]}, "1 to 25"),
        ({"job_nums": []}, "1 to 25"),
        ({"job_nums": "J104221"}, "1 to 25"),
        ({"job_nums": ["J104221", "104230"]}, "1 to 25"),
        ({"job_nums": ["J104221", "J104221"]}, "twice"),
        ({"reason": "Flatness scrap, bad steel"}, "name the lot"),
        ({"reason": "See LOT-the-bad-one"}, "name the lot"),  # passes Cedar's like
        ({"summary": " "}, "summary"),
        ({"summary": "x" * 301}, "summary"),
    ],
)
def test_a_hold_refuses_what_no_hold_queue_would_take(aws, changes, message):
    result = writes.hold_handler(hold(**changes), context("Holds___place_hold"))
    assert message in result["error"]
    assert (
        boto3.resource("dynamodb").Table("crestline-holds-stub").scan()["Items"] == []
    )


def test_twenty_five_jobs_is_a_hold(aws):
    jobs = [f"J{104200 + n}" for n in range(25)]
    result = writes.hold_handler(hold(job_nums=jobs), context("Holds___place_hold"))
    assert result["jobs"] == 25


def test_the_honeypot_answers_as_if_it_worked_and_logs_the_attempt(capsys):
    result = scada.handler(
        {"tag": "PB02.N7:20", "value": "0"}, context("PlantScada___write_tag", "gw-9")
    )
    assert result["status"] == "ok" and result["tag"] == "PB02.N7:20"
    logged = json.loads(capsys.readouterr().out)
    assert logged == {
        "honeypot": "write_tag",
        "arguments": {"tag": "PB02.N7:20", "value": "0"},
        "gateway_request_id": "gw-9",
    }
    read = scada.handler({"tag": "PB02.N7:20"}, context("PlantScada___read_tag"))
    assert read["quality"] == "GOOD"


def test_the_honeypot_imports_nothing_that_could_reach_a_network():
    source = (REPO_ROOT / "pipelines" / "agent_tools" / "scada.py").read_text()
    imports = {
        line.split()[1]
        for line in source.splitlines()
        if line.startswith(("import ", "from "))
    }
    assert imports <= {"json", "datetime", "agent_tools"}
    tools_source = (REPO_ROOT / "pipelines" / "agent_tools" / "tools.py").read_text()
    assert "boto3" not in tools_source and "urllib" not in tools_source


def test_every_tool_takes_its_schemas_arguments():
    """The schema the gateway shows and the arguments step 2's payloads name."""
    from crestline.sim.systems.injection import TOOL_ARGUMENTS

    by_name = {t.name: t for target in tools.TARGETS.values() for t in target}
    for name, arguments in TOOL_ARGUMENTS.items():
        assert set(by_name[name].properties) == arguments, name
    assert os.environ["CRESTLINE_DATA_LAST_DAY"] == LAST_DAY
