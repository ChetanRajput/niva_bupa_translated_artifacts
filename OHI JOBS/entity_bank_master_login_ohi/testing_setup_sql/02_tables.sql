-- Sample setup for entity_bank_master_login_ohi (jobs: entity_bank_master_login_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.FIN_REGISTRATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (
  `APPLICATION_ID` string,
  `CUSTOMER_ID` string,
  `BANK_ACCOUNT_NUMBER` string,
  `BANK_IDENTIFIER_CODE` string,
  `BANK_NAME` string,
  `CHQ_BRANCH` string,
  `LAST_UPDATED_DATE` timestamp,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `RENEWAL_VERSION` string,
  `APPLICATION_ID` string,
  `is_deleted` string,
  `VERSION` bigint,
  `ID` decimal(38,10),
  `CODE` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `IND_LAST_APPROVED_VERSION` string,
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
  `BRANCH_ACCT_NO` string,
  `LG_NAME` string,
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` decimal(38,10),
  `RELA_ID_PERS` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `CODE` string,
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- cur_mdm_master.entity_bank_master_login in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`entity_bank_master_login` (
  `cont_no` string,
  `application_id` string,
  `application_number` string,
  `application_form_id` string,
  `create_date` timestamp,
  `upd_date` timestamp,
  `loan_account_no` string,
  `membership_id` string,
  `bank_account_number` string,
  `bank_ifsc_code` string,
  `bank_name` string,
  `branch_name` string,
  `source_application` string,
  `deletion_status` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `partner_fls_name` string,
  `coinumber` string,
  `RENEWAL_VERSION` decimal(38,10)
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

-- log_db.ohi_entity_bank_master_login_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_entity_bank_master_login_id` (
  `base_id` decimal(38,10)
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
