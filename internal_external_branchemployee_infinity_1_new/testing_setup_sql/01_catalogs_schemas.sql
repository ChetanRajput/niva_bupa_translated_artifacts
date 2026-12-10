-- Sample setup for internal_external_branchemployee_infinity_1_new (jobs: internal_external_branchemployee_infinity_1_new), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

CREATE CATALOG IF NOT EXISTS `nivabupa_dev_audit_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_ctp_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_infinity_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_otc_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_sales_catalog`;

CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_ctp_catalog`.`nivabupa_ctp_raw`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_infinity_catalog`.`nivabupa_infinity_raw`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`;
