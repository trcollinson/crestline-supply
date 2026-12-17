// Either agent role may trace a lot of steel forward to its jobs and
// customers, and a customer's part back to its lots (M6): reads of the ERP.
permit (
  principal is AgentCore::OAuthUser,
  action in [AgentCore::Action::"PlantData___trace_lot", AgentCore::Action::"PlantData___trace_part"],
  resource == AgentCore::Gateway::"${GatewayArn}"
) when {
  principal.hasTag("scope") &&
  (principal.getTag("scope") == "crestline/ops-analyst" ||
   principal.getTag("scope") == "crestline/maintenance-planner")
};
