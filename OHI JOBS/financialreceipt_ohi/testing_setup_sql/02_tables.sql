-- Sample setup for financialreceipt_ohi (jobs: financialreceipt_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.FIN_REGISTRATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (
  `APPLICATION_ID` string,
  `TRANSACTION_DATE` timestamp,
  `RECEIPT_NUMBER` string,
  `MODE_OF_PAYMENT_DESCR` string,
  `PAN_NUMBER` string,
  `AMOUNT` string,
  `BANK_ACCOUNT_NUMBER` string,
  `PAYMENT_BRANCH` string,
  `CARD_NO` string,
  `BUSINESS_TYPE` string,
  `PAPER_REMITTANCE_CODE` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `RTF_DATE_TIME` string,
  `CREATED_BY` string,
  `is_deleted` string,
  `ID` string,
  `etl_update_date` timestamp,
  `CODE_TYPE` string,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `CODE` string,
  `ID` string,
  `APPLICATION_ID` string,
  `is_deleted` string,
  `POLICY_NUMBER` string,
  `IND_LAST_APPROVED_VERSION` string,
  `VERSION` bigint,
  `etl_update_date` timestamp,
  `RENEWAL_VERSION` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_PAYMENTDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_PAYMENTDETAILS_BV` (
  `PAID_BY` string,
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- cur_finance.financialreceipt in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_finance_catalog`.`nivabupa_finance_curated`.`financialreceipt` (
  `transaction_date` timestamp,
  `receipt_id` string,
  `receipt_date` timestamp,
  `mode_of_payment` string,
  `pannumber` string,
  `receipt_amount` decimal(38,10),
  `account_no` string,
  `bankbranch` string,
  `cardno` string,
  `business_type` string,
  `transaction_ref_num` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `cheque_date` timestamp,
  `userid` decimal(38,10),
  `instrumentno` string,
  `instrumenttype` string,
  `application_number` string,
  `deletion_status` string,
  `data_source` string,
  `source_application` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `certificate_number` string,
  `collectionfor` string,
  `payername` string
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

-- log_db.ohi_financialreceipt_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_financialreceipt_incremental_id` (
  `base_id` string
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
