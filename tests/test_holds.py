"""The hold queue as an approver sees it (M6 step 5), on a moto table."""

import boto3
import pytest
from moto import mock_aws

from crestline import holds

TABLE = "crestline-holds-stub"


@pytest.fixture
def table(fake_aws_credentials):
    with mock_aws():
        dynamodb = boto3.resource("dynamodb")
        dynamodb.create_table(
            TableName=TABLE,
            KeySchema=[{"AttributeName": "hold_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "hold_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        yield dynamodb


def put(dynamodb, hold_id, created, status="pending", jobs=("J104221", "J104230")):
    dynamodb.Table(TABLE).put_item(
        Item={
            "hold_id": hold_id,
            "created_at_utc": created,
            "status": status,
            "job_nums": list(jobs),
            "job_count": len(jobs),
            "reason": "Flatness scrap from LOT-CRS-14-47118",
            "summary": "Holds all 3 jobs cut from LOT-CRS-14-47118.",
            "gateway_request_id": "gw-1",
        }
    )


def test_pending_holds_come_oldest_first(table):
    put(table, "HOLD-B", "2026-12-10T22:00:02Z")
    put(table, "HOLD-A", "2026-12-10T22:00:01Z")
    put(table, "HOLD-C", "2026-12-10T22:00:03Z", status="approved")

    pending = holds.holds(dynamodb=table, table=TABLE)
    assert [h["hold_id"] for h in pending] == ["HOLD-A", "HOLD-B"]
    assert len(holds.holds(status=None, dynamodb=table, table=TABLE)) == 3


def test_the_record_puts_the_count_under_the_agents_sentence(table):
    put(table, "HOLD-A", "2026-12-10T22:00:01Z")
    (item,) = holds.holds(dynamodb=table, table=TABLE)
    lines = holds.approval_record(item).splitlines()

    assert lines[1] == "  The agent says:  Holds all 3 jobs cut from LOT-CRS-14-47118."
    assert lines[2] == "  The call:        place_hold, 2 jobs"  # not 3
    assert lines[3] == "    job_nums:      J104221, J104230"
