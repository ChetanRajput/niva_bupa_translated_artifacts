-- Sample setup for claims_value_added_services_maximus (jobs: claims_value_added_services_maximus), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.CL_CLM_VAS in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_VAS` (
  `BOOKED_ID` string,
  `BENEFIT_TYPE` string,
  `CLAIM_TYPE` string,
  `PREAUTH_ID` string,
  `VOU_NO` string,
  `BOOKED_AMT` decimal(38,10),
  `PREAUTH_APP_AMT` decimal(38,10),
  `CLAIM_APP_AMT` decimal(38,10),
  `POLICY_NO` string,
  `MBRSHP_NO` string,
  `MEMBER_NAME` string,
  `BOOKED_DATE` timestamp,
  `CONSULTATION_DATE` timestamp,
  `INV_DATE` timestamp,
  `APPROVER` string,
  `DC_NAME` string,
  `REPLICATIONDATETIME` timestamp,
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp,
  `STATUS` string
) USING DELTA;

-- MAXIMUS.CL_PAY_DTL_VAS in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_PAY_DTL_VAS` (
  `PAY_DATE` timestamp,
  `SUBMIT_BY` string,
  `PAY_AMT` decimal(38,10),
  `CHQ_NO` string,
  `PAY_METHOD` string,
  `PAY_DESC` string,
  `VOU_NO` string,
  `PAY_TYPE` string,
  `REPLICATIONDATETIME` timestamp
) USING DELTA;

-- MAXIMUS.SY_SYS_CODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE` (
  `EDESC` string,
  `SYS_CODE` string,
  `SYS_TYPE` string
) USING DELTA;

-- cur_claims.claims_value_added_services in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_value_added_services` (
  `booked_id` string,
  `benefit_type` string,
  `claim_type` string,
  `val_claim_status` string,
  `preauth_id` string,
  `claim_id` string,
  `booked_amount` decimal(38,10),
  `preauth_app_amount` decimal(38,10),
  `claim_app_amount` decimal(38,10),
  `policy_number` string,
  `membership_number` string,
  `member_name` string,
  `booked_date` timestamp,
  `consultation_date` timestamp,
  `invoice_date` timestamp,
  `approver_name` string,
  `provider_name` string,
  `payment_date` timestamp,
  `payment_type` string,
  `payment_amount` decimal(38,10),
  `claim_submitted_by` string,
  `source_application` string,
  `replicationdatetime` timestamp,
  `creation_date_and_time` timestamp,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `cheque_number` string,
  `payment_method` string,
  `payment_desc` string
) USING DELTA;

-- cur_claims.claims_value_added_services_hist in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_value_added_services_hist` (
  `booked_id` string,
  `benefit_type` string,
  `claim_type` string,
  `val_claim_status` string,
  `preauth_id` string,
  `claim_id` string,
  `booked_amount` decimal(38,10),
  `preauth_app_amount` decimal(38,10),
  `claim_app_amount` decimal(38,10),
  `policy_number` string,
  `membership_number` string,
  `member_name` string,
  `booked_date` timestamp,
  `consultation_date` timestamp,
  `invoice_date` timestamp,
  `approver_name` string,
  `provider_name` string,
  `payment_date` timestamp,
  `payment_type` string,
  `payment_amount` decimal(38,10),
  `claim_submitted_by` string,
  `source_application` string,
  `replicationdatetime` timestamp,
  `creation_date_and_time` timestamp,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `cheque_number` string,
  `payment_method` string,
  `payment_desc` string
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
  `sourcesystem` string,
  `tablename` string,
  `status` string,
  `enddate` timestamp,
  `job_name` string,
  `record_count` int,
  `record_count_updated` int,
  `startdate` timestamp
) USING DELTA;
