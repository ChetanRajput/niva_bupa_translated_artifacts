-- Sample setup for internal_external_branchemployee_cypher_1 (jobs: internal_external_branchemployee_cypher_1), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_cypher_catalog`.`nivabupa_cypher_raw`.`cypher_merged_tbl`;
DROP TABLE IF EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Policy`;
DROP TABLE IF EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Referrer_Detail`;
DROP TABLE IF EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Lead`;
DROP TABLE IF EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Policy`;
DROP TABLE IF EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`parameter`;
DROP TABLE IF EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`internal_external_branchemployee_cypher`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
