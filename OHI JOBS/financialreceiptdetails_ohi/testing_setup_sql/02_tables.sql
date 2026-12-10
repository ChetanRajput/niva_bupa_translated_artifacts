-- Sample setup for financialreceiptdetails_ohi (jobs: financialreceiptdetails_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- LIBRA.CASE_WEBSITE_TRANSACTION in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_libra_catalog`.`nivabupa_libra_raw`.`CASE_WEBSITE_TRANSACTION` (
  `NETAMOUNT` string,
  `SETTLEMENTDATE` timestamp,
  `PGIREFNO` string,
  `TRANSACTIONMODE` string,
  `APPLNO` string,
  `SEQNO` string,
  `REPLICATIONDATETIME` timestamp,
  `UPD_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.FIN_REGISTRATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (
  `CODE` string,
  `RECEIPT_NUMBER` string,
  `APPLICATION_ID` string,
  `AMOUNT` string,
  `TRANSACTION_DATE` timestamp,
  `PAPER_REMITTANCE_CODE` string,
  `MODE_OF_PAYMENT` string,
  `POLICY_NUMBER` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `RTF_DATE_TIME` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `CODE_TYPE` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` string,
  `APPLICATION_ID` string,
  `CODE` string,
  `IND_LAST_APPROVED_VERSION` string,
  `VERSION` bigint,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `RENEWAL_VERSION` string,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` string,
  `RELA_ID_PERS` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `CODE` string,
  `FIRST_NAME` string,
  `NAME` string,
  `ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp
) USING DELTA;

-- cur_finance.financialreceiptdetails in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_finance_catalog`.`nivabupa_finance_curated`.`financialreceiptdetails` (
  `collectiondetailid` string,
  `application_no` string,
  `application_id` string,
  `receipt_amount` decimal(38,10),
  `transaction_ref_num` string,
  `banktrnsid` string,
  `mode_of_payment` string,
  `upd_datetime_src` timestamp,
  `create_datetime_src` timestamp,
  `policy_number` string,
  `receipt_id` string,
  `customer_id` string,
  `settlement_date` timestamp,
  `proposor_name` string,
  `datasource` string,
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `paymentid` int,
  `create_date` timestamp,
  `receipt_date` timestamp,
  `cheque_date` timestamp,
  `refnumber` string,
  `billdesktransactionid` string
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

-- log_db.ohi_financialreceiptdetails_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_financialreceiptdetails_incremental_id` (
  `base_id` string
) USING DELTA;

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
