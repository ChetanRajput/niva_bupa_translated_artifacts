-- Sample setup for ohi_policy_dependancy_status_check (jobs: ohi_policy_dependancy_status_check), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`priority`, `last_load_date`, `t_schema_name`, `remark`) VALUES
  (1, TIMESTAMP'2026-12-10 14:22:33', 'OHI_POLICY', 'SKIPPED - no changed parent records for child'),
  (1, TIMESTAMP'2026-12-10 14:22:33', 'OHI_POLICY', 'SKIPPED - no data available'),
  (903, TIMESTAMP'2001-01-04 00:00:00', '903', '903');
