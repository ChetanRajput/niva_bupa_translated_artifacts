-- Sample setup for internal_external_branchemployee_infinity_1_new (jobs: internal_external_branchemployee_infinity_1_new), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- CTP.CTP_Records in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ctp_catalog`.`nivabupa_ctp_raw`.`CTP_Records` (
  `Application_No` string,
  `Policy_Number` string,
  `Employee_Code` string,
  `Branch_Code` string,
  `CreatedOn` string
) USING DELTA;

-- INFINITY.infinity_app_merged_tbl in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_infinity_catalog`.`nivabupa_infinity_raw`.`infinity_app_merged_tbl` (
  `application_identifier` string,
  `application_id` string,
  `application_number` string,
  `create_datetime_src` timestamp,
  `coinumber` string,
  `is_renewal_signup` boolean,
  `lg_code` string,
  `lg_name` string,
  `lc_code` string,
  `sp_code` string,
  `sp_name` string,
  `rmcode` string,
  `rm_name` string,
  `dsacode` string,
  `dstcode` string,
  `dsaname` string,
  `dstname` string,
  `sourcing_remarksms` string,
  `wmscodesme` string,
  `wmscodesms` string,
  `source_type` string,
  `ipot_date` timestamp,
  `ipot_number` string,
  `department_name` string,
  `subdepartment_name` string,
  `rm_department` string,
  `partner_fls` string,
  `master_policy_number` string,
  `partner_id` string,
  `e_branch_code` string,
  `alpha` string,
  `upd_datetime_src` timestamp,
  `replicationdatetime` timestamp,
  `partner_code` string,
  `lgalpha` string,
  `is_tele_sales_log` string,
  `dsadstcode` string,
  `branch_code` string,
  `branch_name` string,
  `mbhibranchid` string,
  `parentapplicationnumber` string,
  `dsadstname` string,
  `thanosjourneyid` string,
  `wms_code` string,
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
  `CreatedDate` timestamp,
  `MaxAppNo1` string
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

-- cur_mdm_master.partner_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`partner_master` (
  `customer_id` string,
  `agent_code` string
) USING DELTA;

-- cur_sales.internal_external_branchemployee_infinity in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`internal_external_branchemployee_infinity` (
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
  `infinity_wmscodesme` string,
  `infinity_wmscodesms` string,
  `infinity_wmscode` string,
  `infinity_sourcetype` string,
  `infinity_ipot_date` timestamp,
  `infinity_ipot_number` string,
  `infinity_departmentname` string,
  `infinity_subdepartmentname` string,
  `infinity_rmdepartment` string,
  `infinity_dsadstcode` string,
  `infinity_partner_fls` string,
  `employeecode` string,
  `alpha` string,
  `lgalpha` string,
  `branch_code` string,
  `branch_name` string,
  `mbhibranchid` string,
  `parentapplicationnumber` string,
  `dsadstname` string,
  `thanosjourneyid` string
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
