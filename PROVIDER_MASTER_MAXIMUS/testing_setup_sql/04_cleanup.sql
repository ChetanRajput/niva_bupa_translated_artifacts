-- Sample setup for PROVIDER_MASTER_MAXIMUS (jobs: PROVIDER_MASTER_MAXIMUS), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`DC_CITY`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`PV_NETWORK_SET`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`PV_NET_SET_PROV`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`PV_PROVIDER`;
DROP TABLE IF EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE`;
DROP TABLE IF EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`provider_master`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
