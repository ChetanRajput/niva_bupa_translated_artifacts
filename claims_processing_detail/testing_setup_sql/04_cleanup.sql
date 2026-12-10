-- Sample setup for claims_processing_detail (jobs: claims_processing_detail, claims_processing_detail_maximus, claims_processing_detail_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_HIST_LINE`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_TXN_VOU`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_HIST_LINE`;
DROP TABLE IF EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_TXN_VOU`;
DROP TABLE IF EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_processing_detail`;
DROP TABLE IF EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_processing_detail_hist`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
