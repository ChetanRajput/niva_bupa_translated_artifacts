-- Sample setup for dfr_info_ohi (jobs: dfr_info_ohi), env = dev.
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
  `ID` decimal(38,10),
  `is_deleted` string,
  `etl_update_date` timestamp,
  `BASE_TABLE_ID` string,
  `VERSION` string,
  `CREATION_TIMESTAMP` string,
  `IS_SPLIT` boolean,
  `GROSS_PREM_1_Y` decimal(38,10),
  `GROSS_PREM_2_Y` string,
  `MEMBER_CODE` string,
  `GROSS_PREM_3_Y` string,
  `GROSS_PREM_4_Y` string,
  `GROSS_PREM_5_Y` string,
  `NET_PREM_OTH_Y` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBENEFITOSUPSERT_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBENEFITOSUPSERT_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `VERSION` string,
  `MEMBER_CODE` string,
  `RUN_DATE` timestamp,
  `CREATION_TIMESTAMP` timestamp,
  `NCB_ACCUMULATOR_AMOUNT` decimal(38,10),
  `SAFEGUARD_PLUS_AMOUNT` decimal(38,10),
  `OS_NET_PREM_2_Y` string,
  `OS_NET_PREM_3_Y` string,
  `OS_NET_PREM_1_Y` string,
  `BOOSTER_PLUS_AMOUNT` decimal(38,10),
  `OS_NET_PREM_4_Y` string,
  `OS_NET_PREM_5_Y` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRSAVINGUPSERT_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRSAVINGUPSERT_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `VERSION` string,
  `MEMBER_CODE` string,
  `RUN_DATE` timestamp,
  `CREATION_TIMESTAMP` timestamp,
  `NET_PREM_2_YZ_2` string,
  `NET_PREM_Z_2` string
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

-- cur_finance.financialreceipt in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_finance_catalog`.`nivabupa_finance_curated`.`financialreceipt` (
  `application_number` string,
  `mode_of_payment` string,
  `transaction_date` timestamp,
  `source_application` string
) USING DELTA;

-- cur_sales.application_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_master` (
  `application_number` string,
  `application_logged_date` timestamp,
  `customer_id` string,
  `application_id` string,
  `deletion_status` string,
  `source_application` string
) USING DELTA;

-- cur_sales.dfr_info in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`dfr_info` (
  `due_application_number` string,
  `due_application_id` string,
  `due_application_logged_date` timestamp,
  `due_policy_number` string,
  `due_customer_id` string,
  `due_policy_status` string,
  `due_policy_start_date` timestamp,
  `due_policy_end_date` timestamp,
  `due_renewal_date` timestamp,
  `due_policy_nol` decimal(38,10),
  `due_product_name_desc` string,
  `due_plan_id` string,
  `due_product_code` string,
  `due_policy_tenure` decimal(38,10),
  `due_agent_channel` string,
  `due_safe_gaurd_premium` decimal(38,10),
  `due_policy_gwp` decimal(38,10),
  `due_split_flag` boolean,
  `due_policy_si` decimal(38,10),
  `payment_url` string,
  `i_branch_code` string,
  `agent_code` string,
  `no_claim_bonus` decimal(38,10),
  `due_name_of_the_product` string,
  `due_variant` string,
  `due_policy_issuance_date` timestamp,
  `due_channel_name` string,
  `due_business_model` string,
  `due_agent_code` string,
  `due_product_version` string,
  `due_mode_of_payment` string,
  `due_date_of_payment` timestamp,
  `due_si_type` string,
  `claim_taken` boolean,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `replication_date` timestamp,
  `deletion_status` boolean,
  `source_application` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `due_product_name` string,
  `net_premium_two_year_z2` string,
  `gross_premium_two_year_z2` string,
  `net_premium_z2` string,
  `gross_premium_z2` string,
  `online_staff_net_premium_two_yr` string,
  `online_staff_net_premium_three_yr` string,
  `online_staff_net_premium` string,
  `online_staff_gross_premium_two_yr` string,
  `online_staff_gross_premium_three_yr` string,
  `online_staff_gross_premium` string,
  `online_staff_net_premium_four_yr` string,
  `online_staff_net_premium_five_yr` string,
  `gross_premium_three_year_z2` string,
  `gross_premium_four_year_z2` string,
  `gross_premium_five_year_z2` string,
  `net_prem_oth_y` string
) USING DELTA;

-- cur_sales.policy_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (
  `policy_number` string,
  `policy_status` string,
  `policy_start_date` timestamp,
  `policy_end_date` timestamp,
  `policy_nol` decimal(38,10),
  `plan_id` string,
  `product_code` string,
  `policy_tenure` decimal(38,10),
  `agent_channel` string,
  `policy_si` decimal(38,10),
  `i_branch_code` string,
  `policy_issuance_date` timestamp,
  `channel_name` string,
  `business_model` string,
  `agent_code` string,
  `si_type` string,
  `source_application` string
) USING DELTA;

-- cur_sales.policy_product in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_product` (
  `policy_number` string,
  `name_of_the_product` string,
  `card_type_variant` string,
  `product_name` string,
  `product_version` string,
  `product_name_desc` string,
  `source_application` string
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

-- log_db.ohi_dfr_info_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_dfr_info_incremental_id` (
  `base_id` decimal(38,10)
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
