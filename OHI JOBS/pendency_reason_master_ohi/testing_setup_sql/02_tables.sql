-- Sample setup for pendency_reason_master_ohi (jobs: pendency_reason_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (
  `POLICY_GID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string,
  `CURRENT_QC_BUCKET_DESCR` string,
  `RAISE_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `RAISE_REMARKS` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `APPLICATION_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `GID` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `VERSION` bigint,
  `RENEWAL_VERSION` string
) USING DELTA;

-- cur_operations.pendency_reason_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_operations_catalog`.`nivabupa_operations_curated`.`pendency_reason_master` (
  `application_id` string,
  `application_number` string,
  `application_form_id` string,
  `application_status` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `pendency_reason` string,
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

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;

-- log_db.ohi_pendency_reason_master_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_pendency_reason_master_incremental_id` (
  `application_id` decimal(38,10)
) USING DELTA;
