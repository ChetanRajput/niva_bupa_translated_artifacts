-- Sample setup for policy_member_premium_ohi (jobs: policy_member_premium_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.FIN_BASE_FINANCIAL_OBJECTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_BASE_FINANCIAL_OBJECTS_BV` (
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.FIN_FINANCIAL_TRANSACTIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_FINANCIAL_TRANSACTIONS_BV` (
  `ID` string,
  `is_deleted` string,
  `IND_REVERSAL` string,
  `etl_update_date` timestamp,
  `BFOB_ID` string,
  `transaction_id` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_DETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAILS_BV` (
  `FTRN_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string,
  `INSURABLE_ENTITY_CODE` string,
  `COMPONENT_CODE` string,
  `AMOUNT` decimal(38,10)
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_DETAIL_PROC_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAIL_PROC_DATA_BV` (
  `FTDL_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `GENERAL_LEDGER_ACCOUNT` decimal(38,10),
  `IND_INVOICE` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_PROCESS_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_PROCESS_DATA_BV` (
  `FIN_MESSAGE_ID` decimal(38,10),
  `FTRN_ID` string,
  `is_deleted` string,
  `TRANSACTION_CATEGORY` string,
  `etl_update_date` timestamp,
  `POLICY_NUMBER` string,
  `FIN_MESSAGE_HANDLED_DATETIME` timestamp,
  `POLICY_CODE` string,
  `LAST_UPDATED_DATE` timestamp,
  `etl_create_date` timestamp
) USING DELTA;

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `CODE` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_INSURABLE_CLASSES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_INSURABLE_CLASSES_BV` (
  `CODE` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` string,
  `POLICY_NUMBER` string,
  `STATUS` string,
  `is_deleted` string,
  `CODE` string,
  `IND_LAST_APPROVED_VERSION` string,
  `VERSION` bigint,
  `OLDEST_MEMBER_ON_POLICY` string,
  `ADULTS_COVERED` decimal(38,10),
  `CHILD_COVERED` decimal(38,10)
) USING DELTA;

-- OHI_POLICY.POL_POLICY_CONTR_PERIODS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (
  `POLI_ID` string,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `POLI_ID` string,
  `INSE_ID` string,
  `is_deleted` string,
  `ID` string,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `ENPR_ID` string,
  `POEN_ID` string,
  `LAST_UPDATED_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLL_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (
  `ID` string,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `ENPR_ID` string,
  `POEN_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POL_ENROLL_INS_CLASSES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POL_ENROLL_INS_CLASSES_BV` (
  `POEN_ID` string,
  `is_deleted` string,
  `INSC_ID` string
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `CODE` string,
  `is_deleted` string
) USING DELTA;

-- cur_sales.policy_member_premium in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_member_premium` (
  `transaction_id` string,
  `transaction_type` string,
  `policy_no` string,
  `transaction_desc` string,
  `transaction_date` timestamp,
  `cont_no` string,
  `net_premium` decimal(38,10),
  `gross_premium` decimal(38,10),
  `last_upd_date` timestamp,
  `transaction_reporting_date` timestamp,
  `deletion_status` string,
  `source_application` string,
  `business_model` string,
  `adj_code` string,
  `nop` int,
  `policy_nol` decimal(38,10),
  `cont_yymm` string,
  `classid` string,
  `adj_desc` string,
  `replicationdatetime` timestamp,
  `transaction_status` string,
  `batch_run_date` timestamp,
  `nof` decimal(38,10),
  `unique_identifier` decimal(38,10),
  `create_date_src` timestamp,
  `upd_date_src` timestamp,
  `membership_id` string,
  `member_no` string,
  `mbr_risk_startdate` timestamp,
  `mbr_risk_enddate` timestamp,
  `txn_upd_date` timestamp,
  `risk_premium` decimal(38,10),
  `policy_gwp` decimal(38,10),
  `relationship_with_proposer` string,
  `last_updated_date_and_time` timestamp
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

-- log_db.ohi_policy_member_premium_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_policy_member_premium_incremental_id` (
  `transaction_id` decimal(38,10)
) USING DELTA;
