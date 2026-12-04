// Either agent role may read one machine's scrap by day, a month at a
// time, for the five machines that send data (M5). Its own rule, not a
// line in permit_machine_reads, so the read it adds is one file to review.
permit (
  principal is AgentCore::OAuthUser,
  action == AgentCore::Action::"PlantData___scrap_by_day",
  resource == AgentCore::Gateway::"${GatewayArn}"
) when {
  principal.hasTag("scope") &&
  (principal.getTag("scope") == "crestline/ops-analyst" ||
   principal.getTag("scope") == "crestline/maintenance-planner") &&
  context.input.days <= 31 &&
  ["LSR-01", "PB-01", "PB-02", "PEM-01", "PC-LINE"].contains(context.input.machine_id)
};
