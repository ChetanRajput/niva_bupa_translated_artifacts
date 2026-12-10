-- Sample setup for claims_registartion_detail_log (jobs: claims_registartion_detail_log, claims_registartion_detail_maximus_log, claims_registartion_detail_phoenix_log), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_TXN_LINE`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_TXN_LINE`;
DROP TABLE IF EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_registration_details_log`;
DROP TABLE IF EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_registration_details_log_hist`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
