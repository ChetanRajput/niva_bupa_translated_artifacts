-- Sample setup for internal_external_branchemployee_ohi (jobs: internal_external_branchemployee_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_OTHERAGENTDETAILS_BV`;
DROP TABLE IF EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Policy`;
DROP TABLE IF EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Referrer_Detail`;
DROP TABLE IF EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_SubChannel`;
DROP TABLE IF EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Lead`;
DROP TABLE IF EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Policy`;
DROP TABLE IF EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`channel_master`;
DROP TABLE IF EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`employee_master`;
DROP TABLE IF EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`agent_to_channel_temp`;
DROP TABLE IF EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`internal_external_branchemployee`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_internal_external_branchemployee_incremental_id`;
DROP TABLE IF EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator`;
