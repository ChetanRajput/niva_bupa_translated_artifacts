-- Sample setup for portability_master_ohi (jobs: portability_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `IND_LAST_APPROVED_VERSION` string,
  `APPLICATION_ID` string,
  `LAST_UPDATED_DATE` timestamp,
  `CREATION_DATE` timestamp,
  `RENEWAL_VERSION` string,
  `VERSION` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_AGENTDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `START_DATE` timestamp,
  `AGENT_CODE` string,
  `AM_RM_CODE` string,
  `AM_RM_NAME` string,
  `TELESALES_CODE` string,
  `TELESALES_NAME` string,
  `END_DATE` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `ID` decimal(38,10),
  `is_deleted` string,
  `POLI_ID` decimal(38,10),
  `INSE_ID` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_OTHERPORTABILITYDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_OTHERPORTABILITYDETAILS_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string,
  `POLICY_HOLDER_PHONE` string,
  `POLICY_HOLDER_EMAIL` string,
  `POLICY_HOLDER_ADDRESS` string,
  `POLICY_HOLDER_DOB` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `POLICY_HOLDER_NAME` string,
  `FAMILY_SIZE` decimal(38,10),
  `PREVIOUS_INSURER` string,
  `POLICY_NUMBER` string,
  `ID` decimal(38,10),
  `POLICY_START_DATE` timestamp,
  `POLICY_EXPIRY_DATE` timestamp,
  `PRODUCT_TYPE` string,
  `PORT_TENURE` decimal(38,10),
  `PRODUCT_NAME` string,
  `SUM_INSURED` string,
  `NO_CLAIM_BONUS` string,
  `DERIVED_PORT_TYPE_DESCR` string,
  `DERIVED_PORT_TYPE` string
) USING DELTA;

-- cur_sales.portability_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`portability_master` (
  `name_of_policy_holder` string,
  `family_size` decimal(38,10),
  `previous_insurer_name` string,
  `port_policy_number` string,
  `portabilityid` decimal(38,10),
  `first_policy_start_date` timestamp,
  `port_policy_expiry_date` timestamp,
  `policy_type` string,
  `prod_product_name` string,
  `sum_insured` string,
  `cumulative_bonus` string,
  `policy_end_date` timestamp,
  `policy_remarks` string,
  `derived_port_type` string,
  `application_id` string,
  `application_form_id` string,
  `policy_term` decimal(38,10),
  `port_policy_type` string,
  `source_application` string,
  `partner_fls_name` string,
  `deletion_status` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `phone_number` string,
  `port_email_id` string,
  `address` string,
  `product_id` string,
  `date_of_birth` timestamp,
  `upd_date` timestamp,
  `create_date` timestamp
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

-- log_db.ohi_portability_master_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_portability_master_incremental_id` (
  `base_id` decimal(38,10)
) USING DELTA;
