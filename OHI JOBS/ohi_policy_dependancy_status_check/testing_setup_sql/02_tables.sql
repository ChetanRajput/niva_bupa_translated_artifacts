-- Sample setup for ohi_policy_dependancy_status_check (jobs: ohi_policy_dependancy_status_check), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `priority` bigint,
  `last_load_date` timestamp,
  `t_schema_name` string,
  `remark` string
) USING DELTA;
