-- Sample setup for policy_benefit_premium_ohi (jobs: policy_benefit_premium_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- File_Staging.ohi_benefit_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_staging_catalog`.`nivabupa_file_staging_staged`.`ohi_benefit_master` (
  `final_benefit_name` string,
  `benefit_type` string,
  `premium_component_code` string,
  `active` bigint
) USING DELTA;

-- OHI_POLICY.FIN_BASE_FINANCIAL_OBJECTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_BASE_FINANCIAL_OBJECTS_BV` (
  `POLICY_GID` string,
  `is_deleted` string,
  `ID` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.FIN_FINANCIAL_TRANSACTIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_FINANCIAL_TRANSACTIONS_BV` (
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `BFOB_ID` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_DETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAILS_BV` (
  `FTRN_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string,
  `AMOUNT` decimal(38,10),
  `COMPONENT_CODE` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_DETAIL_PROC_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAIL_PROC_DATA_BV` (
  `FTDL_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_PROCESS_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_PROCESS_DATA_BV` (
  `FIN_MESSAGE_ID` decimal(38,10),
  `FTRN_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `POLICY_NUMBER` string,
  `FIN_MESSAGE_HANDLED_DATETIME` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `GID` string,
  `POLICY_NUMBER` string,
  `is_deleted` string,
  `STATUS` string,
  `etl_update_date` timestamp,
  `VERSION` string,
  `APPLICATION_ID` bigint,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp
) USING DELTA;

-- cur_sales.policy_benefit_premium in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_benefit_premium` (
  `transaction_id` string,
  `Policy_no` string,
  `application_id` string,
  `benefit_name` string,
  `benefit_type` string,
  `benefit_premium` decimal(38,10),
  `transaction_date` timestamp,
  `create_date_src` timestamp,
  `upd_date_src` timestamp,
  `benefit_code` string,
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp,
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

-- log_db.ohi_policy_benefit_premium_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_policy_benefit_premium_incremental_id` (
  `base_id` decimal(38,10)
) USING DELTA;
