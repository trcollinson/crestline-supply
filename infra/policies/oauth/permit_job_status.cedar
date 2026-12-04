// Either agent role may look up one job: it is one row, whatever is asked.
permit (
  principal is AgentCore::OAuthUser,
  action == AgentCore::Action::"PlantData___job_status",
  resource == AgentCore::Gateway::"${GatewayArn}"
) when {
  principal.hasTag("scope") &&
  (principal.getTag("scope") == "crestline/ops-analyst" ||
   principal.getTag("scope") == "crestline/maintenance-planner")
};
