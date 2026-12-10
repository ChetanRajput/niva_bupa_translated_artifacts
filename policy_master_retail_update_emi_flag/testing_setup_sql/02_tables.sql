-- Sample setup for policy_master_retail_update_emi_flag (jobs: policy_master_retail_update_emi_flag), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.MR_CONT_EMI_PAYSHD in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CONT_EMI_PAYSHD` (
  `UPD_DATE` timestamp,
  `CONT_NO` string,
  `CONT_YYMM` string,
  `REPLICATIONDATETIME` timestamp
) USING DELTA;

-- cur_sales.policy_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (
  `policy_number` string,
  `emi_flag` string,
  `last_updated_date_and_time` timestamp,
  `cont_no` string,
  `cont_yymm` string,
  `business_model` string,
  `source_application` string,
  `is_master_policy` string,
  `deletion_status` string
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
