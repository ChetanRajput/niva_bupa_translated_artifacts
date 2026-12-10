-- Sample setup for policy_score_group_maximus (jobs: policy_score_group_maximus), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.DC_CITY in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`DC_CITY` (
  `EDESC` string,
  `CITY_CODE` string
) USING DELTA;

-- MAXIMUS.MR_CONTRACT in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CONTRACT` (
  `CONT_NO` string,
  `CONT_YYMM` string,
  `ISMHP` string,
  `ISGCC` string,
  `ISGCI` string,
  `ISGHS` string
) USING DELTA;

-- MAXIMUS.MR_CUSTOMER_TBL in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CUSTOMER_TBL` (
  `CONT_NO` string,
  `CORR_CCITY_CODE` string,
  `CORR_CSTATE_CODE` string
) USING DELTA;

-- MAXIMUS.SY_SYS_CODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE` (
  `EDESC` string,
  `SYS_CODE` string,
  `SYS_TYPE` string
) USING DELTA;

-- cur_mdm_master.policy_score_b2o in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`policy_score_b2o` (
  `policy_number` bigint,
  `final_score` string
) USING DELTA;

-- cur_sales.policy_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (
  `business_type` string,
  `policy_number` bigint,
  `master_policy_number` string,
  `application_id` string,
  `application_no` string,
  `business_model` string,
  `customer_id` string,
  `cont_no` string,
  `cont_yymm` string,
  `renew_year_no` string,
  `product_code` string,
  `policy_issuance_date` timestamp,
  `port_flag` boolean,
  `channel_name` string,
  `sub_channel_name` string,
  `source_application` string,
  `net_premium` decimal(38,10),
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `replicationdatetime` timestamp,
  `is_master_policy` string
) USING DELTA;

-- cur_sales.policy_score in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_score` (
  `policy_number` string,
  `business_type` string,
  `master_policy_number` string,
  `application_id` string,
  `application_no` string,
  `business_model` string,
  `si_type` string,
  `product_type` string,
  `customer_id` string,
  `cont_no` string,
  `cont_yymm` string,
  `renew_year_no` string,
  `product_code` string,
  `product_name` string,
  `policy_issuance_date` timestamp,
  `port_flag` boolean,
  `channel_name` string,
  `sub_channel_name` string,
  `source_application` string,
  `entity_name` string,
  `net_premium` decimal(38,10),
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `replicationdatetime` timestamp,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `geography_rating` string,
  `deduct_amount` decimal(38,10),
  `policy_si` decimal(38,10),
  `acure_care_opted` string,
  `city_name` string,
  `state_name` string,
  `policy_score` string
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
