// Either agent role may read margins by brake and shift, a month at a time.
permit (
  principal is AgentCore::OAuthUser,
  action == AgentCore::Action::"PlantData___job_margin",
  resource == AgentCore::Gateway::"${GatewayArn}"
) when {
  principal.hasTag("scope") &&
  (principal.getTag("scope") == "crestline/ops-analyst" ||
   principal.getTag("scope") == "crestline/maintenance-planner") &&
  context.input.days <= 31
};
