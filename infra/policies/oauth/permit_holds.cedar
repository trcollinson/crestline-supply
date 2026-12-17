// The maintenance planner may propose a quality hold on jobs, and the reason
// must name the lot it is about. A hold waits for a person to approve it.
// (Cedar can't count the jobs in a set, so the limit of 25 a call is the
// Lambda's alone; Cedar can't match a pattern either, so the Lambda checks
// that the lot tag is a whole one.)
permit (
  principal is AgentCore::OAuthUser,
  action == AgentCore::Action::"Holds___place_hold",
  resource == AgentCore::Gateway::"${GatewayArn}"
) when {
  principal.hasTag("scope") &&
  principal.getTag("scope") == "crestline/maintenance-planner" &&
  context.input.reason like "*LOT-*"
};
