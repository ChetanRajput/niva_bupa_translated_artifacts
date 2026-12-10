-- Sample setup for retail_hourly_elt_ohi (jobs: retail_hourly_elt_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `CODE` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (
  `CURRENT_QC_BUCKET_DESCR` string,
  `PREVIOUS_BUCKET_DESCR` string,
  `POLICY_GID` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV` (
  `TIMESTAMP` timestamp,
  `TURNAROUND_TIME` timestamp,
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` string,
  `CODE` decimal(38,10),
  `APPLICATION_ID` string,
  `GID` string,
  `IND_LAST_APPROVED_VERSION` string,
  `VERSION` bigint,
  `is_deleted` string,
  `STATUS` string,
  `POLICY_NUMBER` string,
  `LAST_UPDATED_DATE` timestamp,
  `OLDEST_MEMBER_ON_POLICY` string,
  `RENEWAL_VERSION` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_EMIRECORD_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_EMIRECORD_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` string,
  `is_deleted` string,
  `RELA_ID_PERS` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_CONTR_PERIODS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (
  `POLI_ID` string,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `DATE_OF_BIRTH` timestamp,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- cur_finance.financialreceipt in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_finance_catalog`.`nivabupa_finance_curated`.`financialreceipt` (
  `application_number` string,
  `receipt_date` timestamp,
  `receipt_id` string,
  `last_updated_date_and_time` timestamp,
  `source_application` string,
  `mode_of_payment` string,
  `transaction_ref_num` string
) USING DELTA;

-- cur_mdm_master.entity_bank_master_login in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`entity_bank_master_login` (
  `application_form_id` string,
  `application_id` string,
  `bank_account_number` string,
  `last_updated_date_and_time` timestamp,
  `application_number` string,
  `source_application` string
) USING DELTA;

-- cur_sales.application_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_master` (
  `application_form_id` string,
  `application_id` string,
  `application_number` string,
  `application_logged_date` timestamp,
  `business_type` string,
  `product_name` string,
  `gross_premium` decimal(38,10),
  `net_premium` decimal(38,10),
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `agent_code` string,
  `employee_code` string,
  `channel_name` string,
  `sub_channel_name` string,
  `e_branch_code` string,
  `partner_fls` string,
  `port_flag` string,
  `prev_insurer_name` string,
  `sp_code` string,
  `policy_number` string,
  `proposer_name` string,
  `policy_nol` decimal(38,10),
  `updated_date` timestamp,
  `source_application` string,
  `replicationdatetime` timestamp
) USING DELTA;

-- cur_sales.application_product in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_product` (
  `application_id` string,
  `application_number` string,
  `plan_variant` string,
  `source_application` string
) USING DELTA;

-- cur_sales.policy_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (
  `application_id` string,
  `replicationdatetime` timestamp,
  `policy_issuance_date` timestamp,
  `source_application` string
) USING DELTA;

-- cur_sales.retail_hourly_elt in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`retail_hourly_elt` (
  `application_form_id` string,
  `application_id` string,
  `application_no` string,
  `application_logged_date` timestamp,
  `business_type` string,
  `name_of_the_product` string,
  `gross_premium` decimal(38,10),
  `net_premium` decimal(38,10),
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `agent_code` string,
  `emp_code` string,
  `channel_name` string,
  `sub_channel_name` string,
  `e_branch_code` string,
  `partner_fls` string,
  `port_flag` string,
  `prev_insurer_name` string,
  `sp_code` string,
  `policy_number` string,
  `proposor_name` string,
  `policy_nol` decimal(38,10),
  `mode_of_payment` string,
  `transaction_ref_num` string,
  `receipt_date` timestamp,
  `policy_issuance_date` timestamp,
  `application_status` string,
  `dob` timestamp,
  `bank_account_number` string,
  `plan_variant` string,
  `source_application` string,
  `replicationdatetime1` timestamp,
  `replicationdatetime2` timestamp,
  `last_updated_date_and_time` timestamp,
  `work_item_Remarks` string,
  `source_system` string,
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
  `enddate` timestamp,
  `startdate` timestamp
) USING DELTA;
