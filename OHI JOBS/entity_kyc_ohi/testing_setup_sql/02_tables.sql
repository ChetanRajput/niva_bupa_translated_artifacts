-- Sample setup for entity_kyc_ohi (jobs: entity_kyc_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `CODE` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `CODE` decimal(38,10),
  `IND_LAST_APPROVED_VERSION` string,
  `APPLICATION_ID` bigint,
  `VERSION` string,
  `STATUS` string,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `RELA_ID_PERS` decimal(38,10),
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `POLI_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `INSE_ID` decimal(38,10)
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `CODE` string,
  `GSTIN_NO` string,
  `PAN_NUMBER` string,
  `AADHAR_NUMBER` string,
  `PASSPORT_NUMBER` string,
  `ABHA_ID` string
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_DR_KYCINFORMATION_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_DR_KYCINFORMATION_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `CKYC_NUMBER` string,
  `KYC_IDENTITY_RECORD_NUMBER` string,
  `KYC_ADDRESS_RECORD_NUMBER` string,
  `CKYC_CONSENT` string
) USING DELTA;

-- cur_mdm_master.entity_kyc in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`entity_kyc` (
  `customer_id` string,
  `gst_no` string,
  `pan_number` string,
  `adhaar_no` string,
  `passport_no` string,
  `abha_no` string,
  `ckyc_no` string,
  `kyc_id_number` string,
  `address_id_number` string,
  `kyc_status` string,
  `is_proposor` string,
  `is_proposor_insured` string,
  `cont_no` decimal(38,10),
  `kyc_id_type` string,
  `address_id_type` string,
  `entity_type` string,
  `name_as_per_adhaar` string,
  `name_as_per_gst` string,
  `driving_license_no` string,
  `name_as_per_dl` string,
  `voter_id` string,
  `namer_as_per_voter_id` string,
  `name_as_per_passport` string,
  `ekyc_no` string,
  `abha_address` string,
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `ckyc_id_shortcode` string,
  `ckyc_address_shortcode` string,
  `ckyc_mode` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp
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

-- log_db.ohi_entity_kyc_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_entity_kyc_incremental_id` (
  `base_id` decimal(38,10)
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
