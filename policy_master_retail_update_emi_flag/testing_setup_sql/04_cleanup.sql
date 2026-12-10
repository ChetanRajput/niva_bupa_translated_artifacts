-- Sample setup for policy_master_retail_update_emi_flag (jobs: policy_master_retail_update_emi_flag), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CONT_EMI_PAYSHD`;
DROP TABLE IF EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
