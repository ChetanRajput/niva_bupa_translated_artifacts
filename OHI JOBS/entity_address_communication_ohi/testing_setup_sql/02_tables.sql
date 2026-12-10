-- Sample setup for entity_address_communication_ohi (jobs: entity_address_communication_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` decimal(38,10),
  `CODE` string,
  `APPLICATION_ID` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `IND_LAST_APPROVED_VERSION` string,
  `VERSION` bigint,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `RENEWAL_VERSION` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` decimal(38,10),
  `RELA_ID_PERS` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.REL_ADDRESSES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESSES_BV` (
  `PINCODE_ADDRESS` string,
  `CITY` string,
  `DISTRICT_ADDRESS` string,
  `PINCODE_ADDRESS_DESCR` string,
  `ADDITIONAL_PART_1` string,
  `ADDITIONAL_PART_2` string,
  `ADDITIONAL_PART_3` string,
  `ADDITIONAL_PART_4` string,
  `ADDITIONAL_PART_5` string,
  `RELA_ID` string,
  `is_deleted` string,
  `ADTY_ID` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.REL_ADDRESS_TYPES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESS_TYPES_BV` (
  `ID` string,
  `CODE` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `CODE` string,
  `CITIZENSHIP_COUNTRY_DESCR` string,
  `CITIZENSHIP_COUNTRY` string,
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- cur_mdm_master.entity_address_communication in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`entity_address_communication` (
  `family_id` string,
  `application_id` string,
  `application_number` string,
  `create_date` timestamp,
  `upd_date` timestamp,
  `customer_id` string,
  `country_name` string,
  `country_code` string,
  `pincode` string,
  `city_name` string,
  `district_name` string,
  `state_name` string,
  `address_1` string,
  `address_2` string,
  `address_3` string,
  `address_4` string,
  `address` string,
  `membership_id` string,
  `member_no` string,
  `cont_no` string,
  `address_type` string,
  `source_application` string,
  `deletion_status` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `application_form_id` string,
  `certificate_number` string,
  `upd_date_mr_customer_tbl` timestamp,
  `upd_date_mr_member` timestamp,
  `is_proposer` string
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

-- log_db.ohi_entity_address_communication_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_entity_address_communication_id` (
  `base_id` decimal(38,10)
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
