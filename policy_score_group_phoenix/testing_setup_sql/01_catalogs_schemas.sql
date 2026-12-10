-- Sample setup for policy_score_group_phoenix (jobs: policy_score_group_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

CREATE CATALOG IF NOT EXISTS `nivabupa_dev_audit_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_phoenix_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_sales_catalog`;

CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`;
