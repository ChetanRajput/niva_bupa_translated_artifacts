-- Sample setup for policy_score_group_phoenix (jobs: policy_score_group_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`DC_CITY`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`MR_CUSTOMER_TBL`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`SY_SYS_CODE`;
DROP TABLE IF EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`parameter`;
DROP TABLE IF EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`policy_score_b2o`;
DROP TABLE IF EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master`;
DROP TABLE IF EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_score`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
