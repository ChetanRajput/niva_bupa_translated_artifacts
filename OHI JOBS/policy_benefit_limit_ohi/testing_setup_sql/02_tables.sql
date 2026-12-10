-- Sample setup for policy_benefit_limit_ohi (jobs: policy_benefit_limit_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- File_Staging.ohi_benefit_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_staging_catalog`.`nivabupa_file_staging_staged`.`ohi_benefit_master` (
  `final_benefit_name` string,
  `limit_code` string,
  `active` bigint,
  `opted_code` string
) USING DELTA;

-- OHI_POLICY.PAS_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`PAS_PRODUCTS_BV` (
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `DESCR` string
) USING DELTA;

-- OHI_POLICY.POL_ADD_ONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ADD_ONS_BV` (
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `CODE` string
) USING DELTA;

-- OHI_POLICY.POL_ENROLL_PRODUCT_DETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLL_PRODUCT_DETAILS_BV` (
  `ENPR_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `PROD_ID` string
) USING DELTA;

-- OHI_POLICY.POL_PARAMETER_ALIASES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_ALIASES_BV` (
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `TYPE` string,
  `CODE` string
) USING DELTA;

-- OHI_POLICY.POL_PARAMETER_VALUES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (
  `POEP_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `PARA_ID` string,
  `AMOUNT` string,
  `NUMBER_OF_UNITS` string,
  `PERCENTAGE` string,
  `START_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `POLICY_NUMBER` decimal(38,10),
  `is_deleted` string,
  `STATUS` string,
  `etl_update_date` timestamp,
  `ID` string,
  `APPLICATION_ID` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ADD_ONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ADD_ONS_BV` (
  `POEP_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ADDO_ID` string,
  `START_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `POLI_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLL_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (
  `POEN_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ENPR_ID` string,
  `ID` string,
  `START_DATE` timestamp
) USING DELTA;

-- cur_sales.policy_benefit_limit in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_benefit_limit` (
  `product_key` string,
  `policy_number` string,
  `application_id` string,
  `benefit_name` string,
  `benefit_limit` string,
  `benefit_opted_flag` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `benefit_code` string,
  `benefit_service_provider` string,
  `processarea` string,
  `source_application` string,
  `deletion_status` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `policy_application_key` string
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

-- log_db.ohi_policy_benefit_limit_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_policy_benefit_limit_incremental_id` (
  `policy_number` decimal(38,10)
) USING DELTA;
