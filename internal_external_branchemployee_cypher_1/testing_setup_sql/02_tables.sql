-- Sample setup for internal_external_branchemployee_cypher_1 (jobs: internal_external_branchemployee_cypher_1), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- CYPHER.cypher_merged_tbl in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_cypher_catalog`.`nivabupa_cypher_raw`.`cypher_merged_tbl` (
  `pivotal_appid` string,
  `application_number` string,
  `create_datetime_src` timestamp,
  `coinumber` string,
  `master_policy_number` string,
  `lg_code` string,
  `lg_name` string,
  `rm_code` string,
  `sm_code` string,
  `bdr_code` string,
  `partner_fls` string,
  `upd_datetime_src` timestamp,
  `replicationdatetime` timestamp,
  `segment` string,
  `subsegment` string,
  `agent_code` string,
  `banca_branch_code` string,
  `branchcode` string,
  `sp_code` string,
  `partner_code` string,
  `sublgcode` string,
  `business_segment` string,
  `lgsp_code` string,
  `bdrorrm_code` string,
  `customer_id` string,
  `supervisor_code` string,
  `mailto` string,
  `mail_senton` string,
  `mailsubject` string,
  `sendto` string,
  `senton` string,
  `lccode` string,
  `rapc` string,
  `supervisor_name` string,
  `creation_date_and_time` timestamp
) USING DELTA;

-- OTC.BANCA_COM_Client_Policy in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Policy` (
  `Channel` string,
  `AssignedToUser` string,
  `G_CreatedUserRole` string,
  `G_SourcingType` string,
  `PolicyNumber` string,
  `ClientCode` string
) USING DELTA;

-- OTC.BANCA_COM_Client_Referrer_Detail in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Referrer_Detail` (
  `Referrer_IdLG` string,
  `Referrer_Id` string,
  `Referrer_IdRM` string,
  `ClientCode` string,
  `Id` string
) USING DELTA;

-- OTC.HDFC_COM_Client_Lead in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Lead` (
  `TSEBDRCode` string,
  `SubChannel` string,
  `Channel` string,
  `BankVerifierID` string,
  `MaxAppNo` string,
  `CreatedDate` timestamp
) USING DELTA;

-- OTC.HDFC_COM_Client_Policy in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Policy` (
  `ApplicationNumber` string,
  `PolicyNumber` string,
  `CreatedBy` string,
  `CreatedDate` timestamp
) USING DELTA;

-- cur_mdm_master.parameter in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`parameter` (
  `parameter` string,
  `name` string,
  `key` string,
  `lookup` string
) USING DELTA;

-- cur_sales.internal_external_branchemployee_cypher in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`internal_external_branchemployee_cypher` (
  `application_form_id` string,
  `application_id` string,
  `application_no` string,
  `application_logged_date` timestamp,
  `certificate_number` string,
  `source_channel` string,
  `source_sub_channel` string,
  `banca_sub_channel` string,
  `agent_code` string,
  `wdms_dst_code` string,
  `wdms_telesales_code` string,
  `wdms_am_rm_code` string,
  `wdms_mb_rm_code` string,
  `wdms_am_rm_code_lookup` string,
  `wdms_banca_rm_code` string,
  `wdms_banca_av_code` string,
  `wdms_bm_code` string,
  `wdms_lg_code` string,
  `wdms_posp_code` string,
  `wdms_sp_code` string,
  `wdms_branch` string,
  `wdms_am_rm` string,
  `wdms_rm_code` string,
  `wdms_sp_name` string,
  `wdms_lg_name` string,
  `wdms_banca_branch` string,
  `wdms_am_mobile_number` string,
  `wdms_am_email` string,
  `wdms_banca_branch_code` string,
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
  `source_system` string,
  `sourcing_segment_name` string,
  `sourcing_sub_segment_name` string,
  `e_branch_code` string,
  `bankshortname` string,
  `banknumericcode` string,
  `sub_channel_name` string,
  `channel_name` string,
  `sp_code` string,
  `partner_fls` string,
  `emp_code` string,
  `i_branch_name` string,
  `i_branch_code` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `replicationdatetime` timestamp,
  `source_application` string,
  `deletion_status` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `business_type` string,
  `wdms_branch_name` string,
  `application_identifier` string,
  `cypher_lg_code` string,
  `cypher_lg_name` string,
  `cypher_rm_code` string,
  `cypher_rm_name` string,
  `cypher_sm_code` string,
  `cypher_bdr_code` string,
  `infinity_is_renewal_signup` boolean,
  `infinity_lg_code` string,
  `infinity_lg_name` string,
  `infinity_lc_code` string,
  `infinity_sp_code` string,
  `infinity_sp_name` string,
  `infinity_rm_code` string,
  `infinity_rm_name` string,
  `infinity_dsacode` string,
  `infinity_dstcode` string,
  `infinity_dsaname` string,
  `infinity_dstname` string,
  `infinity_sourcingremarksms` string,
  `infinity_wmscodesme` decimal(38,10),
  `infinity_wmscodesms` decimal(38,10),
  `infinity_wmscode` string,
  `infinity_sourcetype` string,
  `infinity_ipot_date` timestamp,
  `infinity_ipot_number` string,
  `infinity_departmentname` string,
  `infinity_subdepartmentname` string,
  `infinity_rmdepartment` string,
  `sublgcode` string,
  `business_segment` string,
  `lgsp_code` string,
  `bdrorrm_code` string,
  `customer_id` string,
  `supervisor_code` string,
  `mailto` string,
  `mail_senton` string,
  `mailsubject` string,
  `sendto` string,
  `senton` string,
  `cypher_lccode` string,
  `cypher_branchcode` string,
  `rapc` string,
  `supervisor_name` string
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
