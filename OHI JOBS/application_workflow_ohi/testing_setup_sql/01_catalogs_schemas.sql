-- Sample setup for application_workflow_ohi (jobs: application_workflow_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

CREATE CATALOG IF NOT EXISTS `nivabupa_dev_audit_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_operations_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_staging_catalog`;

CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_operations_catalog`.`nivabupa_operations_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_staging_catalog`.`nivabupa_file_staging_staged`;
