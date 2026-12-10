-- Sample setup for mr_cont_discount (jobs: mr_cont_discount), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.MR_CONT_DISCOUNT in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CONT_DISCOUNT` (
  `RECORD_ID` decimal(38,10),
  `CONT_NO` string,
  `CONT_YYMM` string,
  `RENEW_YEAR_NO` string,
  `DISCOUNT_LEVEL` decimal(38,10),
  `DISCOUNT` decimal(38,10),
  `LEVEL_LOCK` decimal(38,10),
  `DISCOUNT_TYPE` string,
  `RECOVERY_PERCENTAGE` decimal(38,10),
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp,
  `EFF_DATE` timestamp,
  `END_DATE` timestamp,
  `VINTAGE_LOADING_TYPE` string,
  `VINTAGE_LOADING_VALUE` decimal(38,10),
  `COHORT_EXP` decimal(38,10),
  `REPLICATIONDATETIME` timestamp
) USING DELTA;

-- cur_sales.mr_cont_discount in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`mr_cont_discount` (
  `record_id` decimal(38,10),
  `cont_no` string,
  `cont_yymm` string,
  `renew_year_no` string,
  `discount_level` decimal(38,10),
  `discount` decimal(38,10),
  `level_lock` decimal(38,10),
  `discount_type` string,
  `recovery_percentage` decimal(38,10),
  `crt_date` timestamp,
  `upd_date` timestamp,
  `eff_date` timestamp,
  `end_date` timestamp,
  `vintage_loading_type` string,
  `vintage_loading_value` decimal(38,10),
  `cohort_exp` decimal(38,10),
  `replicationdatetime` timestamp,
  `last_updated_date_and_time` timestamp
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
