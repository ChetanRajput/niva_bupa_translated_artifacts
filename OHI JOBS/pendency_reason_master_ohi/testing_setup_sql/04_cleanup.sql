-- Sample setup for pendency_reason_master_ohi (jobs: pendency_reason_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_operations_catalog`.`nivabupa_operations_curated`.`pendency_reason_master`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_pendency_reason_master_incremental_id`;
