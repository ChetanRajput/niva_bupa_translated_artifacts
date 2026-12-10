-- Sample setup for internal_external_branchemployee_ohi (jobs: internal_external_branchemployee_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` decimal(38,10),
  `CODE` decimal(38,10),
  `APPLICATION_ID` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `POLICY_NUMBER` string,
  `CHANNEL_DESCR` string,
  `BRANCH_DESCR` string,
  `is_deleted` string,
  `VERSION` bigint,
  `base_id` string,
  `etl_update_date` timestamp,
  `RENEWAL_VERSION` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_AGENTDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `START_DATE` timestamp,
  `AGENT_CODE` string,
  `AM_RM_CODE` string,
  `AM_RM_NAME` string,
  `TELESALES_CODE` string,
  `TELESALES_NAME` string,
  `BM_CODE` string,
  `AM_RM_MOBILE_NUMBER` string,
  `AM_RM_EMAIL` string,
  `END_DATE` timestamp,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_BANCADETAIL_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `START_DATE` timestamp,
  `AGENT_CODE` string,
  `LG_CODE` string,
  `LG_NAME` string,
  `SP_CODE` string,
  `SP_NAME` string,
  `BRANCH_NAME` string,
  `BRANCH_CODE` string,
  `BANK_CUSTOMER_ID` string,
  `AM_RM_CODE` string,
  `END_DATE` timestamp,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_OTHERAGENTDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_OTHERAGENTDETAILS_BV` (
  `LEAD_ID` string,
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OTC.BANCA_COM_Client_Policy in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Policy` (
  `Channel` string,
  `AssignedToUser` string,
  `G_CreatedUserRole` string,
  `G_SourcingType` string,
  `TPPI_CustomerId` string,
  `ApplicationNumber` string,
  `SubChannelID` string,
  `ClientCode` string,
  `REPLICATIONDATETIME` timestamp,
  `base_id` string
) USING DELTA;

-- OTC.BANCA_COM_Client_Referrer_Detail in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Referrer_Detail` (
  `Referrer_IdLG` string,
  `Referrer_Id` string,
  `Referrer_IdRM` string,
  `ClientCode` string,
  `CustomerId` string,
  `Id` string,
  `REPLICATIONDATETIME` timestamp
) USING DELTA;

-- OTC.BANCA_COM_SubChannel in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_SubChannel` (
  `SegmentVertical` string,
  `Channel` string,
  `id` string
) USING DELTA;

-- OTC.HDFC_COM_Client_Lead in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Lead` (
  `TSEBDRCode` string,
  `SubChannel` string,
  `Channel` string,
  `SubSegment` string,
  `BankVerifierID` string,
  `MaxAppNo` string,
  `BranchCodeName` string,
  `CreatedDate` timestamp,
  `REPLICATIONDATETIME` timestamp
) USING DELTA;

-- OTC.HDFC_COM_Client_Policy in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Policy` (
  `CreatedBy` string,
  `ApplicationNumber` string,
  `REPLICATIONDATETIME` timestamp
) USING DELTA;

-- cur_mdm_master.channel_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`channel_master` (
  `sub_channel_id` string,
  `channel_name` string,
  `sub_channel_name` string
) USING DELTA;

-- cur_mdm_master.employee_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`employee_master` (
  `employee_code` string,
  `sub_channel_id` string,
  `emp_branch_code` string,
  `i_branch_name` string
) USING DELTA;

-- cur_sales.agent_to_channel_temp in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`agent_to_channel_temp` (
  `agent_code` string,
  `sub_channel_id` string
) USING DELTA;

-- cur_sales.internal_external_branchemployee in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`internal_external_branchemployee` (
  `application_id` string,
  `application_form_id` string,
  `application_no` string,
  `application_logged_date` timestamp,
  `upd_datetime_src` timestamp,
  `create_datetime_src` timestamp,
  `policy_number` string,
  `agent_code` string,
  `wdms_telesales_code` string,
  `wdms_am_rm_code` string,
  `wdms_lg_code` string,
  `wdms_lg_name` string,
  `wdms_sp_code` string,
  `wdms_sp_name` string,
  `wdms_bm_code` string,
  `wdms_am_mobile_number` string,
  `wdms_am_email` string,
  `wdms_am_rm` string,
  `wdms_banca_branch` string,
  `wdms_banca_branch_code` string,
  `e_branch_code` string,
  `channel_name` string,
  `sub_channel_name` string,
  `source_channel` string,
  `source_sub_channel` string,
  `partner_fls` string,
  `emp_code` string,
  `i_branch_code` string,
  `i_branch_name` string,
  `bancaotc_referrer_id` string,
  `bancaotc_channel` string,
  `hdfclms_createdby` string,
  `hdfclms_tsebdrcode` string,
  `hdfclms_sub_channel` string,
  `hdfclms_channel` string,
  `bancaotclive_referrer_idlg` string,
  `bancaotclive_referrer_idrm` string,
  `bancaotclive_assignedtouser` string,
  `bancaotclive_g_createduserrole` string,
  `bancaotclive_g_sourcingtype` string,
  `hdfclms_bankverifierid` string,
  `source_application` string,
  `deletion_status` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `business_type` string,
  `certificate_number` string,
  `sp_code` string,
  `wdms_branch_name` string,
  `reference_code` string,
  `cif_number` string,
  `bankleadid` string,
  `wdms_mb_rm_code` string,
  `sourcing_segment_name` string,
  `sourcing_sub_segment_name` string
) USING DELTA;

-- log_db.control_prod in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (
  `job_name` string,
  `pid` string,
  `root_pid` string,
  `father_pid` string,
  `table_name` string,
  `status` string,
  `created_date` timestamp,
  `modified_date` timestamp,
  `last_load_date` timestamp
) USING DELTA;

-- log_db.error_logs in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs` (
  `moment` timestamp,
  `pid` string,
  `root_pid` string,
  `father_pid` string,
  `project` string,
  `job` string,
  `context` string,
  `priority` int,
  `type` string,
  `origin` string,
  `message` string,
  `code` int
) USING DELTA;

-- log_db.ods_data_load_status_prod in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod` (
  `pid` string,
  `root_pid` string,
  `father_pid` string,
  `job_name` string,
  `sourcesystem` string,
  `tablename` string,
  `status` string,
  `record_count` int,
  `record_count_updated` int,
  `startdate` timestamp,
  `enddate` timestamp
) USING DELTA;

-- log_db.ohi_internal_external_branchemployee_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_internal_external_branchemployee_incremental_id` (
  `base_id` decimal(38,10),
  `base_code` decimal(38,10)
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
