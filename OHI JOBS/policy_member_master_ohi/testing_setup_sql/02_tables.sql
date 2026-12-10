-- Sample setup for policy_member_master_ohi (jobs: policy_member_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.FIN_BASE_FINANCIAL_OBJECTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_BASE_FINANCIAL_OBJECTS_BV` (
  `ID` string,
  `is_deleted` string,
  `transaction_id` string
) USING DELTA;

-- OHI_POLICY.FIN_FINANCIAL_TRANSACTIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_FINANCIAL_TRANSACTIONS_BV` (
  `BFOB_ID` string,
  `is_deleted` string,
  `ID` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_DETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAILS_BV` (
  `INSURABLE_ENTITY_CODE` string,
  `FTRN_ID` string,
  `is_deleted` string,
  `AMOUNT` decimal(38,10),
  `ID` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_DETAIL_PROC_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAIL_PROC_DATA_BV` (
  `GENERAL_LEDGER_ACCOUNT` decimal(38,10),
  `FTDL_ID` string,
  `is_deleted` string,
  `IND_INVOICE` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_PROCESS_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_PROCESS_DATA_BV` (
  `POLICY_NUMBER` string,
  `FIN_MESSAGE_ID` string,
  `FTRN_ID` string,
  `FIN_MESSAGE_HANDLED_DATETIME` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `CODE` string,
  `ID` string,
  `is_deleted` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ENROLLMENT_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (
  `CODE` string,
  `ID` string,
  `is_deleted` string,
  `PRODUCT_ID` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_INSURABLE_CLASSES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_INSURABLE_CLASSES_BV` (
  `ID` string,
  `is_deleted` string,
  `CODE` string
) USING DELTA;

-- OHI_POLICY.POL_PARAMETER_ALIASES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_ALIASES_BV` (
  `CODE` string,
  `ID` bigint,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_PARAMETER_VALUES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (
  `AMOUNT` decimal(38,10),
  `POEP_ID` string,
  `PARA_ID` bigint,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `START_DATE` timestamp,
  `ID` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` decimal(38,10),
  `CODE` string,
  `POLICY_NUMBER` string,
  `APPLICATION_ID` string,
  `CREATION_DATE` timestamp,
  `POLICY_TERM` string,
  `POLICY_SUB_STATUS` string,
  `IND_LAST_APPROVED_VERSION` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `VERSION` string,
  `STATUS` string,
  `RENEWAL_VERSION` string,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_COVERAGETYPE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_AGENTDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `AGENT_CODE` string,
  `CHANNEL_CODE` string,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` decimal(38,10),
  `RELA_ID_PERS` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICY_CONTR_PERIODS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (
  `POLI_ID` decimal(38,10),
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `INSE_ID` string,
  `ID` decimal(38,10),
  `POLI_ID` decimal(38,10),
  `AGE` decimal(38,10),
  `is_deleted` string,
  `TOTAL_UW_LOADING_PERCENTAGE` decimal(38,10),
  `LAST_UPDATED_DATE` timestamp,
  `etl_update_date` timestamp,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `ENPR_ID` string,
  `POEN_ID` string,
  `AMOUNT` string,
  `POEP_ID` string,
  `PARA_ID` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `EXCLUSION_TYPE_DESCR` string,
  `EXCLUSION_START_DATE` timestamp,
  `EXCLUSION_DESCR_DESCR` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV` (
  `MBR_ENR_STATUS` string,
  `REASON` string,
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLL_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `POEN_ID` decimal(38,10),
  `is_deleted` string,
  `ID` string,
  `ENPR_ID` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POL_ENROLL_INS_CLASSES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POL_ENROLL_INS_CLASSES_BV` (
  `START_DATE` timestamp,
  `POEN_ID` decimal(38,10),
  `is_deleted` string,
  `INSC_ID` string
) USING DELTA;

-- OHI_POLICY.REL_ADDRESSES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESSES_BV` (
  `PINCODE_ADDRESS_DESCR` string,
  `RELA_ID` string,
  `is_deleted` string,
  `ADTY_ID` string
) USING DELTA;

-- OHI_POLICY.REL_ADDRESS_TYPES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESS_TYPES_BV` (
  `ID` string,
  `CODE` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `ID` string,
  `FIRST_NAME` string,
  `MIDDLE_NAME` string,
  `GENDER` string,
  `NAME` string,
  `DATE_OF_BIRTH` timestamp,
  `CODE` string,
  `is_deleted` string,
  `PHONE_NUMBER_BUSINESS` string,
  `PHONE_NUMBER_MOBILE` string,
  `etl_update_date` timestamp
) USING DELTA;

-- cur_sales.policy_member_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_member_master` (
  `membership_id` string,
  `member_no` string,
  `member_start_date` timestamp,
  `member_inception_date` timestamp,
  `member_end_date` timestamp,
  `member_si` decimal(38,10),
  `member_type` string,
  `member_status` string,
  `policy_number` string,
  `certificate_number` string,
  `gpa_sum_insured` decimal(38,10),
  `gcc_sum_insured` decimal(38,10),
  `group_sum_insured` decimal(38,10),
  `sum_insured` decimal(38,10),
  `master_policy_number` string,
  `cont_no` string,
  `application_number` string,
  `product_code` string,
  `term_date` timestamp,
  `mbr_pa_opted` decimal(38,10),
  `corp_employee_code` string,
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `dob` timestamp,
  `age` decimal(38,10),
  `cancellation_reason` string,
  `create_date_src` timestamp,
  `upd_date_src` timestamp,
  `member_1st_inception_date` timestamp,
  `prev_membership_id` string,
  `prev_member_no` string,
  `cont_yymm` string,
  `name` string,
  `replicationdatetime` timestamp,
  `relationship_with_proposer` string,
  `policy_exclusion` string,
  `member_split_reissue_date` timestamp,
  `cumulative_bonus` decimal(38,10),
  `member_effective_date` timestamp,
  `family_id` string,
  `split_app_no_gen_date` timestamp,
  `member_cancellation_date` timestamp,
  `net_premium` decimal(38,10),
  `transaction_status` string,
  `loading_per_member` decimal(38,10),
  `date_of_joining` timestamp,
  `previouspolicyindicator` string,
  `insured_type_ci` string,
  `insured_type_pa` string,
  `mbr_ci_opted` decimal(38,10),
  `prev_cls_eff_date` timestamp,
  `health_coach_opted` string,
  `gender` string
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
  `enddate` timestamp,
  `startdate` timestamp
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;

-- log_db.ohi_policy_member_master_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_policy_member_master_incremental_id` (
  `base_id` decimal(38,10),
  `base_code` decimal(38,10)
) USING DELTA;

-- log_db.ohi_policy_member_premium_incremental_id in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_policy_member_premium_incremental_id` (
  `transaction_id` string
) USING DELTA;
