-- Sample setup for application_master_ohi (jobs: application_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.FIN_REGISTRATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (
  `APPLICATION_ID` string,
  `PAPER_REMITTANCE_CODE` string,
  `BANK_ACCOUNT_NUMBER` string,
  `LAST_UPDATED_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `CODE` string,
  `is_deleted` string,
  `ID` string
) USING DELTA;

-- OHI_POLICY.PAS_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`PAS_PRODUCTS_BV` (
  `CODE` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_AGENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_AGENTS_BV` (
  `CODE` string,
  `FIRST_NAME` string,
  `MIDDLE_NAME` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (
  `POLICY_GID` string,
  `is_deleted` string,
  `ID` string,
  `CURRENT_QC_BUCKET_DESCR` string,
  `PREVIOUS_BUCKET_DESCR` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `EXC_STATUS_DESCR` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `EVENT_CODES` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV` (
  `TIMESTAMP` timestamp,
  `TURNAROUND_TIME` timestamp,
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_ENROLLMENT_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (
  `CODE` string,
  `ID` decimal(38,10),
  `is_deleted` string,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_ENROLL_PRODUCT_DETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLL_PRODUCT_DETAILS_BV` (
  `ENPR_ID` decimal(38,10),
  `is_deleted` string,
  `PROD_ID` string
) USING DELTA;

-- OHI_POLICY.POL_PARAMETER_VALUES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (
  `POEP_ID` string,
  `AMOUNT` decimal(38,10),
  `is_deleted` string,
  `PARA_ID` decimal(38,10),
  `START_DATE` timestamp,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `RENEWAL_VERSION` string,
  `APPLICATION_ID` bigint,
  `is_deleted` string,
  `VERSION` bigint,
  `ID` decimal(38,10),
  `CODE` decimal(38,10),
  `SOURCING_PREMIUM_AMOUNT` decimal(38,10),
  `PAYMENT_AMOUNT` decimal(38,10),
  `TOTAL_PREM_INC_PED` decimal(38,10),
  `UW_CALC_PREMIUM_AMOUNT` decimal(38,10),
  `PREMIUM_AMOUNT` decimal(38,10),
  `POLICY_SUB_STATUS` string,
  `STATUS` string,
  `BRANCH` string,
  `BRANCH_DESCR` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `POLICY_NUMBER` string,
  `EPOLICY_CONSENT` string,
  `PORTABILITY_OPTED_DESCR` string,
  `CHILD_COVERED` decimal(38,10),
  `ADULTS_COVERED` decimal(38,10),
  `UW_REMARK_MESSAGE` string,
  `CHANNEL_DESCR` string,
  `etl_update_date` timestamp,
  `OLDEST_MEMBER_ON_POLICY` string,
  `GID` string,
  `IND_LAST_APPROVED_VERSION` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_COVERAGETYPE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `COVERAGE_TYPE_DESCR` string,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string,
  `base_id` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `POLICY_SETTLEMENT_DATE` timestamp,
  `is_deleted` string,
  `START_DATE` timestamp,
  `etl_update_date` timestamp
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
  `END_DATE` timestamp,
  `is_deleted` string,
  `base_id` string,
  `etl_update_date` timestamp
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
  `END_DATE` timestamp,
  `is_deleted` string,
  `base_id` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_EMIRECORD_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_EMIRECORD_BV` (
  `EMI_PROVIDER_NAME` string,
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` decimal(38,10),
  `RELA_ID_PERS` string,
  `is_deleted` string,
  `START_DATE` timestamp,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICY_CONTR_PERIODS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (
  `POLI_ID` decimal(38,10),
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `POLI_ID` decimal(38,10),
  `DAY_1_PED_LOADING_AMOUNT` decimal(38,10),
  `is_deleted` string,
  `ID` string,
  `LAST_UPDATED_DATE` timestamp,
  `INSE_ID` string,
  `base_id` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV` (
  `PREVIOUS_INSURER` string,
  `POLICY_START_DATE` timestamp,
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLL_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (
  `ID` string,
  `POEN_ID` string,
  `ENPR_ID` decimal(38,10),
  `is_deleted` string,
  `START_DATE` timestamp,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `CODE` string,
  `FIRST_NAME` string,
  `NAME` string,
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_DR_BANKINFO_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_DR_BANKINFO_BV` (
  `BANK_ACC_NUMBER` string,
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OTC.BANCA_COM_Client_Policy in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Policy` (
  `ApplicationNumber` string,
  `SubChannelID` string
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
  `CreatedDate` timestamp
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
  `logical_unit_code` string,
  `sub_channel_id` string
) USING DELTA;

-- cur_sales.agent_to_channel_temp in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`agent_to_channel_temp` (
  `agent_code` string,
  `sub_channel_id` string
) USING DELTA;

-- cur_sales.application_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_master` (
  `application_id` string,
  `application_number` string,
  `application_form_id` string,
  `i_branch_code` string,
  `i_branch_name` string,
  `application_logged_date` timestamp,
  `application_status` string,
  `application_cancellation_date` timestamp,
  `master_policynumber` string,
  `epolicy_consent` string,
  `port_flag` string,
  `policy_nol` int,
  `upd_datetime_src` timestamp,
  `create_datetime_src` timestamp,
  `policy_number` string,
  `stp_nstp` string,
  `agent_code` string,
  `agent_name` string,
  `employee_code` string,
  `e_branch_code` string,
  `sp_code` string,
  `partner_fls` string,
  `si_type` string,
  `customer_id` string,
  `proposer_name` string,
  `partner_id` string,
  `application_si` decimal(38,10),
  `logical_unit_code` string,
  `channel_name` string,
  `sub_channel_name` string,
  `agent_channel` string,
  `prev_insurer_name` string,
  `first_policy_start_date` timestamp,
  `policy_issuance_date` timestamp,
  `business_model` string,
  `product_type` string,
  `plan_id` string,
  `created_date` timestamp,
  `updated_date` timestamp,
  `source_application` string,
  `deletion_status` string,
  `source_system` string,
  `business_type` string,
  `gross_premium` decimal(38,10),
  `net_premium` decimal(38,10),
  `app_inward_date` timestamp,
  `customer_signed_date` timestamp,
  `customer_account_no` string,
  `instrument_no` string,
  `instrument_bank_account_no` string,
  `discrepant_flag` string,
  `product_name` string,
  `replicationdatetime` timestamp,
  `sourcing_segment_name` string,
  `sourcing_sub_segment_name` string,
  `last_updated_date_and_time` timestamp,
  `sourcing_premium_amount` decimal(38,10),
  `payment_amount` decimal(38,10),
  `total_prem_inc_ped` decimal(38,10),
  `final_premium_amount` decimal(38,10),
  `day_1_ped_loading_amount` decimal(38,10),
  `RENEWAL_VERSION` decimal(38,10),
  `business_type_1` string,
  `emi_provider_name` string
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

-- log_db.ohi_application_master_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_application_master_incremental_id` (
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
