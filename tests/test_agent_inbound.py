"""The gateway's OAuth front door (`-c agentInbound=jwt`), checked without AWS.

Amazon Quick can't sign IAM requests, so the same gateway can take OAuth
tokens instead: a Cognito pool with one client-credentials app client per
role. The point to hold onto is how little changes. The tools, the
Lambdas, and the engine stay; each permit changes only in how it names the
caller; the forbid is the same file; and without the flag the template is
exactly what it was.
"""

import json
import re
from pathlib import Path

import pytest
from aws_cdk import assertions

from app import build_app

REPO = Path(__file__).resolve().parent.parent
POLICIES = REPO / "infra" / "policies"
OAUTH = POLICIES / "oauth"


def template(**context) -> assertions.Template:
    base = json.loads((REPO / "infra" / "cdk.json").read_text())["context"]
    app = build_app(base | {"aws:cdk:bundling-stacks": []} | context)
    return assertions.Template.from_stack(app.node.find_child("CrestlineAgent"))


@pytest.fixture(scope="module")
def iam() -> assertions.Template:
    return template()


@pytest.fixture(scope="module")
def jwt() -> assertions.Template:
    return template(agentInbound="jwt")


def gateway(t: assertions.Template) -> dict:
    (found,) = t.find_resources("AWS::BedrockAgentCore::Gateway").values()
    return found["Properties"]


def policies(t: assertions.Template) -> dict[str, str]:
    """Each policy's Cedar text, as written in its file, by name."""
    return {
        r["Properties"]["Name"]: r["Properties"]["Definition"]["Cedar"]["Statement"][
            "Fn::Sub"
        ][0]
        for r in t.find_resources("AWS::BedrockAgentCore::Policy").values()
    }


def not_about_the_caller(path: Path) -> list[str]:
    return [line for line in path.read_text().splitlines() if "principal" not in line]


@pytest.mark.parametrize("path", sorted(OAUTH.glob("*.cedar")), ids=lambda p: p.stem)
def test_each_oauth_permit_differs_from_its_iam_twin_only_in_the_caller(path):
    twin = POLICIES / path.name
    assert twin.exists(), "every OAuth rule is a port of an IAM one"
    assert not_about_the_caller(path) == not_about_the_caller(twin)
    text = path.read_text()
    assert "IamEntity" not in text and "AWS::AccountId" not in text
    assert "principal is AgentCore::OAuthUser" in text
    assert set(re.findall(r'getTag\("scope"\) == "([^"]+)"', text)) <= {
        "crestline/ops-analyst",
        "crestline/maintenance-planner",
    }


def test_every_iam_permit_has_an_oauth_port_and_the_forbid_is_shared():
    ported = {p.name for p in OAUTH.glob("*.cedar")}
    assert ported == {p.name for p in POLICIES.glob("permit_*.cedar")}
    assert not (OAUTH / "forbid_plant_scada.cedar").exists()


def test_without_the_flag_nothing_about_the_front_door_changes(iam):
    assert gateway(iam)["AuthorizerType"] == "AWS_IAM"
    assert "AuthorizerConfiguration" not in gateway(iam)
    assert gateway(iam)["ProtocolConfiguration"]["Mcp"]["SupportedVersions"] == [
        "2025-11-25"
    ]
    assert not iam.find_resources("AWS::Cognito::UserPool")
    assert "Inbound" not in iam.find_outputs("*")
    assert (
        policies(iam)["permit_job_status"]
        == (POLICIES / "permit_job_status.cedar").read_text()
    )


def test_with_the_flag_the_gateway_checks_cognito_tokens_from_two_clients(jwt):
    props = gateway(jwt)
    assert props["AuthorizerType"] == "CUSTOM_JWT"
    authorizer = props["AuthorizerConfiguration"]["CustomJWTAuthorizer"]
    assert len(authorizer["AllowedClients"]) == 2
    assert "openid-configuration" in json.dumps(authorizer["DiscoveryUrl"])
    # A client we don't control may open with an older MCP version.
    assert "2025-03-26" in props["ProtocolConfiguration"]["Mcp"]["SupportedVersions"]
    # The rest of the gateway is untouched: same engine, same mode.
    assert props["PolicyEngineConfiguration"]["Mode"] == "ENFORCE"


def test_each_role_is_one_client_credentials_app_client_with_one_scope(jwt):
    clients = jwt.find_resources("AWS::Cognito::UserPoolClient")
    assert len(clients) == 2
    for client in clients.values():
        props = client["Properties"]
        assert props["AllowedOAuthFlows"] == ["client_credentials"]
        assert props["GenerateSecret"] is True
        assert len(props["AllowedOAuthScopes"]) == 1
    (server,) = jwt.find_resources("AWS::Cognito::UserPoolResourceServer").values()
    assert server["Properties"]["Identifier"] == "crestline"
    assert {s["ScopeName"] for s in server["Properties"]["Scopes"]} == {
        "ops-analyst",
        "maintenance-planner",
    }


def test_the_permits_come_from_the_oauth_folder_and_the_forbid_stays(jwt, iam):
    found = policies(jwt)
    assert set(found) == set(policies(iam)), "the same rules, by name"
    for name, text in found.items():
        folder = POLICIES if name.startswith("forbid_") else OAUTH
        assert text == (folder / f"{name}.cedar").read_text()


def test_no_secret_is_in_the_template_or_its_outputs(jwt):
    outputs = jwt.find_outputs("*")
    assert {"Inbound", "UserPoolId", "TokenUrl"} <= set(outputs)
    assert {"OpsAnalystClientId", "MaintenancePlannerClientId"} <= set(outputs)
    assert "secret" not in json.dumps(outputs).lower()


def test_an_unknown_front_door_is_refused():
    with pytest.raises(ValueError, match="agentInbound"):
        template(agentInbound="apikey")


def test_the_oauth_gateway_is_a_new_resource_because_the_type_cannot_change(jwt, iam):
    """AgentCore refuses to change an existing gateway's authorizer type, so
    the flag swaps in a gateway of another name rather than editing it."""
    assert set(jwt.find_resources("AWS::BedrockAgentCore::Gateway")) == {"OAuthGateway"}
    assert set(iam.find_resources("AWS::BedrockAgentCore::Gateway")) == {"Gateway"}
    assert gateway(jwt)["Name"] == "crestline-agent-oauth"
