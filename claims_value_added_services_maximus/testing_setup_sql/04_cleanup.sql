-- Sample setup for claims_value_added_services_maximus (jobs: claims_value_added_services_maximus), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_VAS`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_PAY_DTL_VAS`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE`;
DROP TABLE IF EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_value_added_services`;
DROP TABLE IF EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_value_added_services_hist`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
