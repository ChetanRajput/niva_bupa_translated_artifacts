-- Sample setup for ohi_policy_premium_transaction (jobs: ohi_policy_premium_transaction), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.FIN_BASE_FINANCIAL_OBJECTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_BASE_FINANCIAL_OBJECTS_BV` (
  `POLICY_GID` string,
  `CALC_PERIOD_START_DATE` timestamp,
  `POLICY_CONTRACT_START_DATE` timestamp,
  `ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.FIN_FINANCIAL_TRANSACTIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_FINANCIAL_TRANSACTIONS_BV` (
  `IND_REVERSAL` string,
  `CREATION_DATE` timestamp,
  `TOTAL_AMOUNT` decimal(38,10),
  `PROCESS_ID` string,
  `VERSION` decimal(38,10),
  `CALC_INPUT_DATE` timestamp,
  `ID` decimal(38,10),
  `BFOB_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_DETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAILS_BV` (
  `INSURABLE_ENTITY_CODE` decimal(38,10),
  `INSURABLE_ENTITY_TYPE` string,
  `COMPONENT_CODE` string,
  `AMOUNT` decimal(38,10),
  `PRODUCT_CODE` string,
  `FTRN_ID` decimal(38,10),
  `is_deleted` string,
  `ID` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_DETAIL_PROC_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAIL_PROC_DATA_BV` (
  `REVENUE_RECOGNITION_DATE` timestamp,
  `COUNTERPARTY_QUALIFIER` string,
  `START_DATE` timestamp,
  `IND_INVOICE` string,
  `ACCOUNTING_BULKING_CRITERIA` string,
  `GENERAL_LEDGER_ACCOUNT_OFFSET` decimal(38,10),
  `END_DATE` timestamp,
  `GENERAL_LEDGER_ACCOUNT` decimal(38,10),
  `INVOICE_LINE_BULKING_CRITERIA` string,
  `INVOICE_BULKING_CRITERIA` string,
  `FTDL_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.FIN_TRANS_PROCESS_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_PROCESS_DATA_BV` (
  `SETTLED_DATE` timestamp,
  `FIN_MESSAGE_RESULT` string,
  `POLICY_CONTRACT_END_DATE` timestamp,
  `FIN_TRANSACTION_SET_GROUPING` string,
  `CANCELLATION_REASON` string,
  `INVOICE_DATE` timestamp,
  `FIN_MESSAGE_HANDLED_DATETIME` timestamp,
  `APPLICATION_ID` string,
  `POLICY_CODE` decimal(38,10),
  `FIN_MESSAGE_ID` decimal(38,10),
  `TRANSACTION_CATEGORY` string,
  `POLICY_NUMBER` decimal(38,10),
  `FIN_MESSAGE_BULKING_GROUP` string,
  `REGISTRATION_REFERENCE` string,
  `IND_SUPERSEDED` string,
  `FTRN_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `PLAN_NAME` string,
  `CHANNEL_DESCR` string,
  `POLICY_TERM` string,
  `ADULTS_COVERED` decimal(38,10),
  `CHILD_COVERED` decimal(38,10),
  `APPLICATION_ID` string,
  `IND_LAST_APPROVED_VERSION` string,
  `POLICY_SUB_STATUS` string,
  `VERSION` string,
  `GID` string,
  `ID` string,
  `POLICY_NUMBER` decimal(38,10),
  `STATUS` string,
  `is_deleted` string
) USING DELTA;

-- cur_ohi.ohi_policy_premium_transaction in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_catalog`.`nivabupa_ohi_curated`.`ohi_policy_premium_transaction` (
  `PLAN_NAME` string,
  `CHANNEL_DESCR` string,
  `POLICY_TERM` string,
  `ADULTS_COVERED` decimal(38,10),
  `CHILD_COVERED` decimal(38,10),
  `IND_LAST_APPROVED_VERSION` string,
  `POLICY_SUB_STATUS` string,
  `REVENUE_RECOGNITION_DATE` timestamp,
  `INSURABLE_ENTITY_CODE` decimal(38,10),
  `INSURABLE_ENTITY_TYPE` string,
  `POLICY_GID` string,
  `CALC_PERIOD_START_DATE` timestamp,
  `POLICY_CONTRACT_START_DATE` timestamp,
  `IND_REVERSAL` string,
  `CREATION_DATE` timestamp,
  `TOTAL_AMOUNT` decimal(38,10),
  `PROCESS_ID` string,
  `VERSION` decimal(38,10),
  `CALC_INPUT_DATE` timestamp,
  `FTRN_ID` decimal(38,10),
  `SETTLED_DATE` string,
  `COMPONENT_CODE` string,
  `AMOUNT` decimal(38,10),
  `COUNTERPARTY_QUALIFIER` string,
  `START_DATE` timestamp,
  `IND_INVOICE` string,
  `ACCOUNTING_BULKING_CRITERIA` string,
  `GENERAL_LEDGER_ACCOUNT_OFFSET` decimal(38,10),
  `END_DATE` timestamp,
  `GENERAL_LEDGER_ACCOUNT` decimal(38,10),
  `INVOICE_LINE_BULKING_CRITERIA` string,
  `INVOICE_BULKING_CRITERIA` string,
  `FIN_MESSAGE_RESULT` string,
  `POLICY_CONTRACT_END_DATE` timestamp,
  `FIN_TRANSACTION_SET_GROUPING` string,
  `CANCELLATION_REASON` string,
  `INVOICE_DATE` string,
  `FIN_MESSAGE_HANDLED_DATETIME` timestamp,
  `APPLICATION_ID` string,
  `POLICY_CODE` decimal(38,10),
  `FIN_MESSAGE_ID` decimal(38,10),
  `TRANSACTION_CATEGORY` string,
  `POLICY_NUMBER` decimal(38,10),
  `FIN_MESSAGE_BULKING_GROUP` string,
  `REGISTRATION_REFERENCE` string,
  `IND_SUPERSEDED` string,
  `BFOB_ID` decimal(38,10),
  `PRODUCT_CODE` string,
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
