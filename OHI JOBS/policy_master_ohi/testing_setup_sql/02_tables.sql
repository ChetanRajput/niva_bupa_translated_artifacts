-- Sample setup for policy_master_ohi (jobs: policy_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.OHI_REFERENCE_SHEET_GLCHANNELVALUE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_REFERENCE_SHEET_GLCHANNELVALUE_BV` (
  `CHANNELCODE` string,
  `GLCHANNELCODE` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (
  `POLICY_GID` string,
  `ID` string,
  `CODE` string,
  `IND_LAST_APPROVED_VERSION` string,
  `POLICY_NUMBER` string,
  `POLICY_SUB_STATUS` string,
  `VERSION` string,
  `STATUS` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV` (
  `BASE_TABLE_ID` string,
  `TIMESTAMP` timestamp,
  `EVENT_CODES` string
) USING DELTA;

-- OHI_POLICY.POL_ENROLLMENT_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (
  `UIN` string,
  `PRODUCT_ID` string,
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp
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
  `APPLICATION_ID` string,
  `POLICY_NUMBER` string,
  `VERSION` bigint,
  `is_deleted` string,
  `STATUS` string,
  `CODE` decimal(38,10),
  `IND_LAST_APPROVED_VERSION` string,
  `ID` decimal(38,10),
  `CREATION_DATE` timestamp,
  `POLICY_TRANSACTION_TYPE` string,
  `POLICY_SUB_STATUS` string,
  `POLICY_TERM` string,
  `PORTABILITY_OPTED_DESCR` string,
  `POLICY_FREQUENCY_DESCR` string,
  `CHILD_COVERED` decimal(38,10),
  `ADULTS_COVERED` decimal(38,10),
  `CHANNEL_DESCR` string,
  `LAST_UPDATED_DATE` timestamp,
  `BRANCH` string,
  `BRANCH_DESCR` string,
  `etl_update_date` timestamp,
  `GID` string,
  `CHANNEL` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_COVERAGETYPE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `COVERAGE_TYPE_DESCR` string,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `START_DATE` timestamp,
  `POLICY_SETTLEMENT_DATE` timestamp,
  `is_deleted` string,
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

-- OHI_POLICY.POL_POLICIES_DR_EMIRECORD_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_EMIRECORD_BV` (
  `EMI_PROVIDER_NAME` string,
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV` (
  `REASON_FOR_CANCELLATION` string,
  `CANC_EFFECTIVE_DATE` timestamp,
  `DATE_OF_REQUEST` timestamp,
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` decimal(38,10),
  `is_deleted` string,
  `RELA_ID_PERS` string,
  `START_DATE` timestamp,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_CONTR_PERIODS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (
  `POLI_ID` decimal(38,10),
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `ID` string,
  `POLI_ID` decimal(38,10),
  `is_deleted` string,
  `LAST_UPDATED_DATE` timestamp,
  `AGE` string,
  `INSE_ID` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLL_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (
  `ID` string,
  `POEN_ID` string,
  `is_deleted` string,
  `START_DATE` timestamp,
  `ENPR_ID` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `CODE` string,
  `ID` string,
  `is_deleted` string,
  `FIRST_NAME` string,
  `NAME` string,
  `etl_update_date` timestamp,
  `base_id` string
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
  `sub_channel_id` string,
  `emp_branch_code` string,
  `i_branch_name` string,
  `logical_unit_code` string
) USING DELTA;

-- cur_sales.agent_to_channel_temp in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`agent_to_channel_temp` (
  `agent_code` string,
  `sub_channel_id` string
) USING DELTA;

-- cur_sales.policy_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (
  `cont_no` string,
  `family_id` string,
  `policy_number` string,
  `master_policy_number` string,
  `application_id` string,
  `application_no` string,
  `policy_status` string,
  `si_type` string,
  `policy_start_date` timestamp,
  `policy_end_date` timestamp,
  `policy_tenure` decimal(38,10),
  `port_flag` boolean,
  `payment_frequency` string,
  `policy_termination_reason` string,
  `policy_cancellation_effective_date` timestamp,
  `emp_code` string,
  `agent_code` string,
  `service_agent_code` string,
  `partner_fls` string,
  `e_branch_code` string,
  `sp_code` string,
  `policy_nol` int,
  `proposer_name` string,
  `bill_cycle` int,
  `policy_inception_date` timestamp,
  `policy_cancellation_date` timestamp,
  `channel_name` string,
  `sub_channel_name` string,
  `agent_channel` string,
  `policy_si` decimal(38,10),
  `customer_id` string,
  `eldest_member_age` int,
  `i_branch_code` string,
  `i_branch_name` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `product_code` string,
  `creation_date_and_time` timestamp,
  `upd_date` timestamp,
  `logical_unit_code` string,
  `lob` string,
  `business_model` string,
  `product_type` string,
  `business_type` string,
  `split_flag` string,
  `is_master_policy` string,
  `deletion_status` string,
  `source_application` string,
  `bupa_branch_code` string,
  `branch_location` string,
  `policy_issuance_date` timestamp,
  `net_premium` decimal(38,10),
  `gross_premium` decimal(38,10),
  `agent_transfer` string,
  `email_start_dat` timestamp,
  `emi_flag` string,
  `reinstated_date` timestamp,
  `replicationdatetime` timestamp,
  `uin_no` string,
  `sourcing_segment_name` string,
  `sourcing_sub_segment_name` string,
  `emi_provider_name` string,
  `last_updated_date_and_time` timestamp,
  `renew_year_no` decimal(38,10),
  `renewed__policy_no` string,
  `previous_policy_no` string,
  `gl_channel` string
) USING DELTA;

-- cur_sales.policy_premium in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_premium` (
  `policy_no` string,
  `transaction_date` timestamp,
  `net_premium` decimal(38,10),
  `gross_premium` decimal(38,10),
  `source_application` string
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

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;

-- log_db.ohi_policy_master_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_policy_master_incremental_id` (
  `base_id` decimal(38,10),
  `base_code` decimal(38,10)
) USING DELTA;
