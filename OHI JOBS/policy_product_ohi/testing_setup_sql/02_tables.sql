-- Sample setup for policy_product_ohi (jobs: policy_product_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `CODE` string,
  `is_deleted` string,
  `ID` decimal(38,10)
) USING DELTA;

-- OHI_POLICY.PAS_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`PAS_PRODUCTS_BV` (
  `DESCR` string,
  `ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_AGENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_AGENTS_BV` (
  `CODE` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (
  `POLICY_GID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` decimal(38,10)
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ENROLLMENT_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (
  `CODE` string,
  `DESCR` string,
  `PRODUCT_ID` string,
  `ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_ENROLL_PRODUCT_DETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLL_PRODUCT_DETAILS_BV` (
  `ENPR_ID` decimal(38,10),
  `is_deleted` string,
  `PROD_ID` decimal(38,10)
) USING DELTA;

-- OHI_POLICY.POL_PARAMETER_ALIASES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_ALIASES_BV` (
  `ID` decimal(38,10),
  `CODE` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_PARAMETER_VALUES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (
  `POEP_ID` decimal(38,10),
  `PARA_ID` decimal(38,10),
  `AMOUNT` string,
  `is_deleted` string,
  `START_DATE` timestamp,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` decimal(38,10),
  `VERSION` string,
  `POLICY_NUMBER` string,
  `ADULTS_COVERED` decimal(38,10),
  `CHILD_COVERED` decimal(38,10),
  `PLAN_NAME` string,
  `ROOM_RENT_MODIFICATION` string,
  `IS_ACH_SIOPTED_DESCR` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `RENEWAL_VERSION` string,
  `APPLICATION_ID` string,
  `is_deleted` string,
  `STATUS` string,
  `OLDEST_MEMBER_ON_POLICY` string,
  `CODE` string,
  `etl_update_date` timestamp,
  `GID` string,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_COVERAGETYPE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `COVERAGE_TYPE` string,
  `COVERAGE_TYPE_DESCR` string,
  `is_deleted` string,
  `START_DATE` timestamp,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_AGENTDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (
  `SALES_BRANCH` string,
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `AGENT_CODE` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_BANCADETAIL_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `AGENT_CODE` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_GL_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_GL_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `PRODUCT` string,
  `LOB` string,
  `is_deleted` string,
  `START_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `RELA_ID_PERS` decimal(38,10)
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `PED_TENURE` string,
  `POLI_ID` decimal(38,10),
  `is_deleted` string,
  `ID` decimal(38,10),
  `INSE_ID` decimal(38,10),
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV` (
  `WAITING_PERIOD_APPLICABLE` string,
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLL_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (
  `ID` decimal(38,10),
  `POEN_ID` decimal(38,10),
  `ENPR_ID` decimal(38,10),
  `is_deleted` string,
  `START_DATE` timestamp,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- cur_sales.policy_product in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_product` (
  `policy_number` string,
  `application_id` string,
  `adultcovered` decimal(38,10),
  `childcovered` decimal(38,10),
  `name_of_the_product` string,
  `card_type_variant` string,
  `product_name_desc` string,
  `plan_id` string,
  `plan_limit` decimal(38,10),
  `floater_limit` decimal(38,10),
  `pa_limit` decimal(38,10),
  `corp_floater_limit` decimal(38,10),
  `plan_type` string,
  `si_type` string,
  `si_type_new_temp` string,
  `preexist_wait_period` decimal(38,10),
  `product_code` string,
  `product_version` string,
  `waitingperiod` string,
  `maternity` string,
  `si_mandate` string,
  `roomcategory` string,
  `deduct_amount` decimal(38,10),
  `deduct_amount_d` decimal(38,10),
  `network_category` string,
  `cover_type_desc` string,
  `policy_score` decimal(38,10),
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `updated_date_policy_master` timestamp,
  `replicationdatetime` timestamp,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `sales_zone` string,
  `product_name` string,
  `product_gl` string,
  `line_of_business` string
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

-- log_db.ohi_policy_product_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_policy_product_incremental_id` (
  `base_id` decimal(38,10),
  `base_code` decimal(38,10)
) USING DELTA;
