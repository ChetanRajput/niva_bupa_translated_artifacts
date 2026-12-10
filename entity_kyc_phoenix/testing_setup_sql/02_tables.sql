-- Sample setup for entity_kyc_phoenix (jobs: entity_kyc_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- PHOENIX.MR_CUSTOMER_TBL in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`MR_CUSTOMER_TBL` (
  `PIVOTAL_ID` string,
  `CONT_NO` bigint,
  `PROP_NOT_INS` string,
  `GSTIN_NO` string,
  `KYC_DONE` string,
  `PAN_NO` string,
  `AADHAR_NO` string,
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp,
  `REPLICATIONDATETIME` timestamp
) USING DELTA;

-- cur_mdm_master.entity_kyc in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`entity_kyc` (
  `customer_id` string,
  `ckyc_no` string,
  `cont_no` bigint,
  `is_proposor` string,
  `is_proposor_insured` string,
  `gst_no` string,
  `kyc_id_type` string,
  `address_id_type` string,
  `kyc_id_number` string,
  `address_id_number` string,
  `kyc_status` string,
  `entity_type` string,
  `pan_number` string,
  `pan_issued_date` timestamp,
  `adhaar_no` string,
  `ckyc_id_shortcode` string,
  `ckyc_address_shortcode` string,
  `ckyc_mode` string,
  `name_as_per_adhaar` string,
  `adhaar_issued_date` timestamp,
  `name_as_per_gst` string,
  `gst_issued_date` timestamp,
  `driving_license_no` string,
  `name_as_per_dl` string,
  `driving_license_issued_date` timestamp,
  `driving_license_validity_to` timestamp,
  `voter_id` string,
  `namer_as_per_voter_id` string,
  `passport_no` string,
  `name_as_per_passport` string,
  `passport_issued_date` timestamp,
  `passport_validity_to` timestamp,
  `ekyc_no` string,
  `abha_no` string,
  `abha_address` string,
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `replicationdatetime` timestamp
) USING DELTA;

-- cur_mdm_master.entity_kyc_hist in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`entity_kyc_hist` (
  `customer_id` string,
  `ckyc_no` string,
  `cont_no` bigint,
  `is_proposor` string,
  `is_proposor_insured` string,
  `gst_no` string,
  `kyc_id_type` string,
  `address_id_type` string,
  `kyc_id_number` string,
  `address_id_number` string,
  `kyc_status` string,
  `entity_type` string,
  `pan_number` string,
  `pan_issued_date` timestamp,
  `adhaar_no` string,
  `name_as_per_adhaar` string,
  `adhaar_issued_date` timestamp,
  `name_as_per_gst` string,
  `gst_issued_date` timestamp,
  `driving_license_no` string,
  `name_as_per_dl` string,
  `driving_license_issued_date` timestamp,
  `driving_license_validity_to` timestamp,
  `voter_id` string,
  `namer_as_per_voter_id` string,
  `passport_no` string,
  `name_as_per_passport` string,
  `passport_issued_date` timestamp,
  `passport_validity_to` timestamp,
  `ekyc_no` string,
  `abha_no` string,
  `abha_address` string,
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `hist_load_date` timestamp,
  `ckyc_id_shortcode` string,
  `ckyc_address_shortcode` string,
  `ckyc_mode` string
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
