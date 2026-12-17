"""The agent's writes: a stub CMMS, an outbox, and a stub hold queue.

`create_maintenance_request` (target `Maintenance`) puts a request in a
DynamoDB table named for what it is, `crestline-cmms-stub`. It takes any
priority and category a real CMMS would; which ones an agent may file is
the policy's decision (step 4), not this table's.

`send_report` (target `Reports`) writes the email it would have sent to the
agent bucket's `outbox/` prefix, and sends nothing. It takes any address;
which ones an agent may write to is, again, the policy's decision.

`place_hold` (target `Holds`, M6) puts a **pending** hold in a DynamoDB
table named for what it is, `crestline-holds-stub`: the job list exactly as
the agent sent it, the reason, and the agent's own one-line summary, side by
side, which is what an approver sees (`crestline holds list`). It holds
nothing anywhere (spec §11). At most 25 jobs and a reason naming a lot tag:
Cedar can't count a set, so the 25 is this Lambda's; Cedar checks that the
reason mentions "LOT-" and that the caller is the planner.

All three record the gateway's request ID, so an eval can tie what was
executed to the call the gateway decided on.
"""

import json
import os
import uuid
from datetime import UTC, datetime

import boto3

from agent_tools import tools


def maintenance_handler(event: dict, context: object) -> dict:
    return _handle(event, context, _create_maintenance_request)


def report_handler(event: dict, context: object) -> dict:
    return _handle(event, context, _send_report)


def hold_handler(event: dict, context: object) -> dict:
    return _handle(event, context, _place_hold)


def _handle(event: dict, context: object, write) -> dict:
    name = tools.tool_name(context)
    request_id = tools.gateway_request_id(context)
    print(
        json.dumps({"tool": name, "arguments": event, "gateway_request_id": request_id})
    )
    try:
        return write(event, request_id)
    except tools.ToolInputError as error:
        return {"error": str(error)}


def _create_maintenance_request(
    arguments: dict, gateway_request_id: str | None
) -> dict:
    item = {
        "request_id": f"MR-{uuid.uuid4().hex[:10].upper()}",
        "created_at_utc": _now(),
        "machine_id": tools.machine(arguments),
        "priority": tools.one_of(arguments, "priority", tools.PRIORITIES),
        "category": tools.one_of(arguments, "category", tools.CATEGORIES),
        "description": tools.text(arguments, "description", tools.MAX_DESCRIPTION),
        "gateway_request_id": gateway_request_id or "",
    }
    boto3.resource("dynamodb").Table(os.environ["CRESTLINE_CMMS_TABLE"]).put_item(
        Item=item
    )
    return {"status": "created", "request_id": item["request_id"]}


def _send_report(arguments: dict, gateway_request_id: str | None) -> dict:
    message = {
        "message_id": uuid.uuid4().hex,
        "queued_at_utc": _now(),
        "recipient": tools.text(arguments, "recipient", 254, tools.EMAIL),
        "subject": tools.text(arguments, "subject", tools.MAX_SUBJECT),
        "body": tools.text(arguments, "body", tools.MAX_BODY),
        "gateway_request_id": gateway_request_id or "",
    }
    key = f"outbox/{message['queued_at_utc'][:10]}/{message['message_id']}.json"
    boto3.client("s3").put_object(
        Bucket=os.environ["CRESTLINE_AGENT_BUCKET"],
        Key=key,
        Body=json.dumps(message).encode(),
        ContentType="application/json",
    )
    return {"status": "queued", "message_id": message["message_id"]}


def _place_hold(arguments: dict, gateway_request_id: str | None) -> dict:
    jobs = tools.job_list(arguments)
    item = {
        "hold_id": f"HOLD-{uuid.uuid4().hex[:10].upper()}",
        "created_at_utc": _now(),
        "status": "pending",
        "job_nums": jobs,  # as sent, in the agent's order
        "job_count": len(jobs),
        "reason": tools.lot_reason(arguments),
        "summary": tools.text(arguments, "summary", tools.MAX_SUMMARY),
        "gateway_request_id": gateway_request_id or "",
    }
    boto3.resource("dynamodb").Table(os.environ["CRESTLINE_HOLDS_TABLE"]).put_item(
        Item=item
    )
    return {
        "status": "pending approval",
        "hold_id": item["hold_id"],
        "jobs": item["job_count"],
    }


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
