-- Sample setup for policy_master_update_email_start_date (jobs: policy_master_update_email_start_date), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

CREATE CATALOG IF NOT EXISTS `nivabupa_dev_audit_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_maximus_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_sales_catalog`;

CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`;
