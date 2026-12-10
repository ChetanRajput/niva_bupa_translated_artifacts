-- Sample setup for ohi_registration (jobs: ohi_registration), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.FIN_REGISTRATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (
  `CODE` string,
  `APPLICATION_ID` decimal(38,10),
  `POLICY_CODE` decimal(38,10),
  `CODE_TYPE` string,
  `AMOUNT` decimal(38,10),
  `CREATION_DATE` timestamp,
  `TRANSACTION_DATE` timestamp,
  `CUSTOMER_ID` decimal(38,10),
  `CUSTOMER_NAME` string,
  `TRANSACTION_ID` string,
  `RECEIPT_NUMBER` string,
  `PAYMENT_BANK_DETAILS_DESCR` string,
  `MODE_OF_PAYMENT_DESCR` string,
  `PAPER_REMITTANCE_CODE` string,
  `REGISTRATION_SUB_STATUS_DESCR` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `CODE` decimal(38,10),
  `APPLICATION_ID` string,
  `VERSION` string,
  `STATUS` string,
  `POLICY_FREQUENCY_DESCR` string,
  `RENEWAL_VERSION` string,
  `is_deleted` string
) USING DELTA;

-- cur_ohi.ohi_registration in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_catalog`.`nivabupa_ohi_curated`.`ohi_registration` (
  `CODE` string,
  `APPLICATION_ID` decimal(38,10),
  `POLICY_CODE` decimal(38,10),
  `CODE_TYPE` string,
  `AMOUNT` decimal(38,10),
  `CREATION_DATE` timestamp,
  `TRANSACTION_DATE` timestamp,
  `CUSTOMER_ID` decimal(38,10),
  `CUSTOMER_NAME` string,
  `TRANSACTION_ID` string,
  `RECEIPT_NUMBER` string,
  `PAYMENT_BANK_DETAILS_DESCR` string,
  `MODE_OF_PAYMENT_DESCR` string,
  `PAPER_REMITTANCE_CODE` string,
  `REGISTRATION_SUB_STATUS_DESCR` string,
  `POLICY_FREQUENCY_DESCR` string,
  `LAST_REFRESH` timestamp,
  `LAST_UPDATED_DATE_AND_TIME` timestamp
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
