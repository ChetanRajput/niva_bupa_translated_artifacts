-- Sample setup for policy_master_update_previous_renewed_policy_no (jobs: policy_master_update_previous_renewed_policy_no), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- cur_sales.policy_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (
  `policy_number` string,
  `previous_policy_no` string,
  `renewed__policy_no` string,
  `last_updated_date_and_time` timestamp,
  `cont_no` string,
  `renew_year_no` string,
  `source_application` string,
  `business_model` string,
  `upd_datetime_src` timestamp,
  `replicationdatetime` timestamp,
  `upd_date` timestamp
) USING DELTA;

-- cur_sales.policy_member_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_member_master` (
  `policy_number` string,
  `prev_membership_id` string,
  `source_application` string,
  `member_status` string,
  `membership_id` string,
  `upd_date_src` timestamp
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

-- log_db.policy_master_cont_no_delta in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`policy_master_cont_no_delta` (
  `cont_no` string
) USING DELTA;
