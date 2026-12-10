-- Sample setup for claims_payment (jobs: claims_payment, claims_payment_maximus, claims_payment_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.CL_CLM_PAYMENT_SETTING in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_PAYMENT_SETTING` (
  `CLM_BANK_HOLDER_NAME` string,
  `CLM_PAY_METHOD` string,
  `VOU_NO` string
) USING DELTA;

-- MAXIMUS.CL_PAY_DTL in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_PAY_DTL` (
  `PAY_AMT` decimal(38,10),
  `PAY_DATE` timestamp,
  `VOU_NO` string,
  `CHQ_NO` string,
  `SEQ_NO` bigint,
  `PAY_DESC` string,
  `BATCH_ID` bigint,
  `SUBMIT_BY` string,
  `REPLICATIONDATETIME` timestamp,
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp,
  `PAY_METHOD` string,
  `PAY_TYPE` string
) USING DELTA;

-- MAXIMUS.CL_PAY_DTL_history in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_PAY_DTL_history` (
  `SEQ_NO` bigint,
  `header_change_oper` string,
  `UPD_DATE` timestamp,
  `REPLICATIONDATETIME` timestamp
) USING DELTA;

-- MAXIMUS.SY_SYS_CODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE` (
  `EDESC` string,
  `SYS_CODE` string,
  `SYS_TYPE` string
) USING DELTA;

-- PHOENIX.CL_CLM_PAYMENT_SETTING in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_PAYMENT_SETTING` (
  `CLM_BANK_HOLDER_NAME` string,
  `CLM_PAY_METHOD` string,
  `VOU_NO` string
) USING DELTA;

-- PHOENIX.CL_PAY_DTL in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_PAY_DTL` (
  `PAY_AMT` decimal(38,10),
  `PAY_DATE` timestamp,
  `VOU_NO` string,
  `CHQ_NO` string,
  `SEQ_NO` bigint,
  `PAY_DESC` string,
  `BATCH_ID` bigint,
  `SUBMIT_BY` string,
  `REPLICATIONDATETIME` timestamp,
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp,
  `PAY_METHOD` string,
  `PAY_TYPE` string
) USING DELTA;

-- PHOENIX.CL_PAY_DTL_history in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_PAY_DTL_history` (
  `SEQ_NO` bigint,
  `header_change_oper` string,
  `UPD_DATE` timestamp,
  `REPLICATIONDATETIME` timestamp
) USING DELTA;

-- PHOENIX.SY_SYS_CODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`SY_SYS_CODE` (
  `EDESC` string,
  `SYS_CODE` string,
  `SYS_TYPE` string
) USING DELTA;

-- cur_claims.claims_payment in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_payment` (
  `claim_id` string,
  `payment_sequence_no` bigint,
  `final_payment` decimal(38,10),
  `payment_mode` string,
  `payer_name` string,
  `payment_date` timestamp,
  `reference_id` string,
  `payment_method` string,
  `payment_description` string,
  `payment_batch_id` bigint,
  `payment_type` string,
  `claim_type` string,
  `replicationdatetime` timestamp,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp
) USING DELTA;

-- cur_claims.claims_payment_hist in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_payment_hist` (
  `claim_id` string,
  `payment_sequence_no` bigint,
  `final_payment` decimal(38,10),
  `payment_mode` string,
  `payer_name` string,
  `payment_date` timestamp,
  `reference_id` string,
  `payment_method` string,
  `payment_description` string,
  `payment_batch_id` bigint,
  `payment_type` string,
  `claim_type` string,
  `replicationdatetime` timestamp,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp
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
