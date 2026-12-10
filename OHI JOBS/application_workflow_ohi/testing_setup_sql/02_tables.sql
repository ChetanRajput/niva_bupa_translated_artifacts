-- Sample setup for application_workflow_ohi (jobs: application_workflow_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- File_Staging.parameter in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_staging_catalog`.`nivabupa_file_staging_staged`.`parameter` (
  `name` string,
  `parameter` string,
  `key` string,
  `lookup` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (
  `POLICY_GID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `TIMESTAMP` timestamp,
  `CURRENT_QC_BUCKET` string,
  `PREVIOUS_QC_BUCKET` string,
  `ASSIGNED_BY` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `APPLICATION_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` bigint,
  `GID` string,
  `POLICY_NUMBER` string,
  `CODE` string,
  `IND_LAST_APPROVED_VERSION` string,
  `VERSION` bigint,
  `STATUS` string,
  `RENEWAL_VERSION` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` bigint,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `RELA_ID_PERS` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `POLI_ID` bigint,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `LOADING_AMOUNT` decimal(38,10)
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `CODE` string
) USING DELTA;

-- cur_operations.application_workflow in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_operations_catalog`.`nivabupa_operations_curated`.`application_workflow` (
  `work_item_sequence` bigint,
  `flag_for_date` string,
  `application_id` string,
  `application_no` string,
  `application_form_id` string,
  `policy_number` string,
  `application_status` string,
  `previous_application_status` string,
  `wrok_item_entry_date` timestamp,
  `wrok_item_exit_date` timestamp,
  `user_id` string,
  `category` string,
  `sub_category` string,
  `is_cancelled` string,
  `customer_id` string,
  `uw_loading_amount` decimal(38,10),
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `source_application` string,
  `deletion_status` string,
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

-- log_db.ohi_application_workflow_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_application_workflow_incremental_id` (
  `application_id` decimal(38,10)
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
