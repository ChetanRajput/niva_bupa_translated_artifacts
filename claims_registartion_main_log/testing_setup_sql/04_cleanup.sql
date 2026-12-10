-- Sample setup for claims_registartion_main_log (jobs: claims_registartion_main_log, claims_registartion_maximus_log, claims_registartion_phoenix_log), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CA_PREAUTH_EPISODE`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLAIM_TRACKER`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_TXN_VOU`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_WDMS_WORKITEM_MAPPING`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_TRACKER_WRK`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_TRACKER_WRK_NEW`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_TRACKER_WRK_TOTAL`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CT_CALL`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`DB_DISABILITY`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`FI_AGENCY_MASTER`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`FI_FRA_IND_DETAIL`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CA_PREAUTH_EPISODE`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLAIM_TRACKER`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_TXN_VOU`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CT_CALL`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`DB_DISABILITY`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`FI_FRA_IND_DETAIL`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`SY_SYS_CODE`;
DROP TABLE IF EXISTS `nivabupa_dev_wdms_catalog`.`nivabupa_wdms_raw`.`W_CLM_EXT_TABLE`;
DROP TABLE IF EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_registrations_log`;
DROP TABLE IF EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_registrations_log_hist`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`rejected_records`;
