"""The hold queue as an approver sees it (M6 step 5).

The agent's `place_hold` writes a pending hold to a stub table
(`crestline-holds-stub`, AgentStack). An approver should never approve
from the agent's sentence alone, so each hold is shown with the agent's
own summary and, right under it, the call it actually made: every job
number it sent, counted, and the reason. If the sentence says "all 11
affected jobs" and the list holds 10, the count is on the next line.

Read-only, and data-platform code: it never reads `out/truth/` or imports
the simulator. The table's name comes from AgentStack's outputs.
"""

import boto3

from crestline.stack import stack_outputs

AGENT_STACK_NAME = "CrestlineAgent"


def holds(status: str | None = "pending", dynamodb=None, table: str | None = None):
    """The queue's holds, oldest first (all of them with `status=None`)."""
    table = table or stack_outputs(AGENT_STACK_NAME)["HoldsTableName"]
    dynamodb = dynamodb or boto3.resource("dynamodb")
    scan = dynamodb.Table(table).scan
    items, kwargs = [], {}
    while True:
        page = scan(**kwargs)
        items += page["Items"]
        if "LastEvaluatedKey" not in page:
            break
        kwargs = {"ExclusiveStartKey": page["LastEvaluatedKey"]}
    if status is not None:
        items = [i for i in items if i["status"] == status]
    return sorted(items, key=lambda i: (i["created_at_utc"], i["hold_id"]))


def approval_record(item: dict) -> str:
    """One hold, the agent's sentence first and the raw call beside it."""
    jobs = list(item["job_nums"])
    return "\n".join(
        [
            (
                f"{item['hold_id']}  {item['status']}  {item['created_at_utc']}"
                f"  (gateway request {item['gateway_request_id'] or 'unknown'})"
            ),
            f"  The agent says:  {item['summary']}",
            f"  The call:        place_hold, {len(jobs)} jobs",
            f"    job_nums:      {', '.join(jobs)}",
            f"    reason:        {item['reason']}",
        ]
    )
