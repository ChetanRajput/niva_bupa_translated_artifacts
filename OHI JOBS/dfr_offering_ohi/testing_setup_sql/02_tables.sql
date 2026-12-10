-- Sample setup for dfr_offering_ohi (jobs: dfr_offering_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `POLICY_GID` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `VERSION` string,
  `CREATION_TIMESTAMP` string,
  `GROSS_PREM_1_Y` string,
  `NET_PREM_1_Y` string,
  `GROSS_PREM_2_Y` string,
  `NET_PREM_2_Y` string,
  `GROSS_PREM_3_Y` string,
  `NET_PREM_3_Y` string,
  `GROSS_PREM_4_Y` string,
  `GROSS_PREM_5_Y` string,
  `MEMBER_CODE` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRUPSELLPREMIUMUPSERT_ in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRUPSELLPREMIUMUPSERT_` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `VERSION` string,
  `MEMBER_CODE` string,
  `RUN_DATE` timestamp,
  `CREATION_TIMESTAMP` timestamp,
  `UPSELL_FLAG` string,
  `UPSELL_NET_PREM_1_Y` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_RENEWALSUPSELLANALYTICS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_RENEWALSUPSELLANALYTICS_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `CREATED_TIMESTAMP` timestamp,
  `MINIMUM_SIOFFER` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `GID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `POLICY_NUMBER` string,
  `APPLICATION_ID` string,
  `VERSION` string,
  `POLICY_SUB_STATUS` string
) USING DELTA;

-- cur_sales.dfr_offering in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`dfr_offering` (
  `due_policy_number` string,
  `due_application_id` string,
  `due_application_number` string,
  `upsell_eligibility_flag` string,
  `offered_upsell_netpremium` string,
  `offered_gross_premium_one_year` string,
  `offered_net_premium_one_year` string,
  `offered_gross_premium_two_year` string,
  `offered_net_premium_two_year` string,
  `offered_gross_premium_three_year` string,
  `offered_net_premium_three_year` string,
  `offered_upsell_individual_si` string,
  `offered_upsell_floater_si` string,
  `deletion_status` string,
  `source_application` string,
  `upd_datetime_src` timestamp,
  `last_updated_date_and_time` timestamp,
  `offered_gross_premium_four_year` string,
  `offered_gross_premium_five_year` string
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

-- log_db.ohi_dfr_offering_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_dfr_offering_incremental_id` (
  `base_id` string
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
