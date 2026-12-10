-- Sample setup for policy_global_update_policy_issuance_date (jobs: policy_global_update_policy_issuance_date), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- cur_sales.policy_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (
  `policy_number` string,
  `policy_issuance_date` timestamp,
  `net_premium` decimal(38,10),
  `gross_premium` decimal(38,10),
  `policy_nol` decimal(38,10),
  `cont_no` string,
  `cont_yymm` string,
  `is_master_policy` string
) USING DELTA;

-- cur_sales.policy_member_premium in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_member_premium` (
  `transaction_date` timestamp,
  `cont_no` string,
  `cont_yymm` string,
  `policy_nol` decimal(38,10),
  `policy_gwp` decimal(38,10),
  `gross_premium` decimal(38,10),
  `business_model` string,
  `transaction_status` string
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
