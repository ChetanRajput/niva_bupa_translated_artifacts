-- Sample setup for ohi_dependancy_status_check (jobs: ohi_dependancy_status_check), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- log_db.control_prod in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (
  `job_name` string,
  `status` string,
  `created_date` timestamp,
  `modified_date` timestamp
) USING DELTA;
