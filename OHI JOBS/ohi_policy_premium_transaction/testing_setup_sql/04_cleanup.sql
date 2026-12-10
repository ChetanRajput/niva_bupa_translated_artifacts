-- Sample setup for ohi_policy_premium_transaction (jobs: ohi_policy_premium_transaction), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_BASE_FINANCIAL_OBJECTS_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_FINANCIAL_TRANSACTIONS_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAILS_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAIL_PROC_DATA_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_PROCESS_DATA_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_catalog`.`nivabupa_ohi_curated`.`ohi_policy_premium_transaction`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
