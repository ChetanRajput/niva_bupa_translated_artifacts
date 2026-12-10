-- Sample setup for policy_score_retail (jobs: policy_score_retail), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.BT_PLAN in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`BT_PLAN` (
  `PLAN_ID` string,
  `PROD_TYPE` string,
  `DEDUCT_AMOUNT` decimal(38,10),
  `ACUTE_CARE_OPTED` string,
  `PLAN_TYPE` string,
  `CARD_TYPE` string,
  `ADULT_COVERED` decimal(38,10),
  `CHILD_COVERED` decimal(38,10)
) USING DELTA;

-- MAXIMUS.DC_CITY in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`DC_CITY` (
  `EDESC` string,
  `CITY_CODE` string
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

-- cur_mdm_master.geography_mapping in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`geography_mapping` (
  `geography_rating` string,
  `geography_key` string
) USING DELTA;

-- cur_mdm_master.policy_score_grid in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`policy_score_grid` (
  `product_ma` string,
  `deductible_min_limit` decimal(38,10),
  `deductible_max_limit` decimal(38,10),
  `plan_type` string,
  `si_min_limit` string,
  `si_max_limit` string,
  `port_flag` string,
  `city_ma` string,
  `channel` string,
  `score` string
) USING DELTA;

-- cur_sales.application_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_master` (
  `application_number` string,
  `port_flag` string,
  `create_datetime_src` timestamp,
  `source_application` string
) USING DELTA;

-- cur_sales.policy_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (
  `policy_number` string,
  `business_type` string,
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
  `channel_name` string,
  `sub_channel_name` string,
  `source_application` string,
  `entity_name` string,
  `net_premium` decimal(38,10),
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `replicationdatetime` timestamp,
  `policy_si` bigint,
  `plan_id` string
) USING DELTA;

-- cur_sales.policy_product in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_product` (
  `si_type` string,
  `product_name` string,
  `policy_number` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp
) USING DELTA;

-- cur_sales.policy_score in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_score` (
  `business_type` string,
  `policy_number` string,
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
  `net_premium` decimal(38,10),
  `policy_score` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `replicationdatetime` timestamp,
  `entity_name` string,
  `deletion_status` string,
  `source_application` string,
  `geography_rating` string,
  `deduct_amount` decimal(38,10),
  `policy_si` decimal(38,10),
  `acure_care_opted` string,
  `city_name` string,
  `state_name` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp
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

-- log_db.policy_score_b2c_delta in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`policy_score_b2c_delta` (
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
  `state_name` string
) USING DELTA;
