-- Sample setup for claims_deduction_reason_master_phoenix (jobs: claims_deduction_reason_master_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- PHOENIX.CL_REJ_CODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_REJ_CODE` (
  `REJ_CODE` string,
  `OVR_ALLOW` string,
  `PROV_STATUS` string,
  `MBR_STATUS` string,
  `PARTIAL_REJ` string,
  `REJ_TYPE` string,
  `PROV_REJ_DESC` string,
  `MBR_REJ_DESC` string,
  `REPLICATIONDATETIME` timestamp,
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp
) USING DELTA;

-- cur_mdm_master.claims_deduction_reason_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`claims_deduction_reason_master` (
  `rejection_code` string,
  `ovrall_allow_flag` string,
  `prov_status` string,
  `member_status` string,
  `partial_reject_flag` string,
  `rejection_type_code` string,
  `prov_rejection_description` string,
  `member_rejection_description` string,
  `replicationdatetime` timestamp,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `source_application` string
) USING DELTA;

-- log_db.control_prod in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (
  `job_name` string,
  `table_name` string,
  `status` string,
  `created_date` timestamp,
  `modified_date` timestamp,
  `root_pid` string,
  `pid` string,
  `father_pid` string,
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
  `sourcesystem` string,
  `tablename` string,
  `status` string,
  `enddate` timestamp,
  `job_name` string,
  `record_count` int,
  `record_count_updated` int,
  `startdate` timestamp
) USING DELTA;
