-- Sample setup for claims_registartion_detail_log (jobs: claims_registartion_detail_log, claims_registartion_detail_maximus_log, claims_registartion_detail_phoenix_log), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.CL_CLM_TXN_LINE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_TXN_LINE` (
  `VOU_NO` string,
  `LINE_NO` int,
  `SERIAL_NO` int,
  `BEN_HEAD` string,
  `DIAG_CODE` string,
  `PROC_CODE` string,
  `DIAG_DESC` string,
  `PROC_DESC` string,
  `SERV_CODE` string,
  `SERV_DESC` string,
  `SERV_TYPE` string,
  `QTY` int,
  `REJ_QTY` int,
  `REJ_AMT` decimal(38,10),
  `REJ_REASON` string,
  `REJ_DESC` string,
  `REPLICATIONDATETIME` timestamp,
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp,
  `STATUS` string,
  `UPD_USER` string,
  `PRESENT_AMT` int
) USING DELTA;

-- PHOENIX.CL_CLM_TXN_LINE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_TXN_LINE` (
  `VOU_NO` string,
  `LINE_NO` int,
  `SERIAL_NO` int,
  `BEN_HEAD` string,
  `DIAG_CODE` string,
  `PROC_CODE` string,
  `DIAG_DESC` string,
  `PROC_DESC` string,
  `SERV_CODE` string,
  `SERV_DESC` string,
  `SERV_TYPE` string,
  `QTY` int,
  `REJ_QTY` int,
  `REJ_AMT` decimal(38,10),
  `REJ_REASON` string,
  `REJ_DESC` string,
  `REPLICATIONDATETIME` timestamp,
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp,
  `STATUS` string,
  `UPD_USER` string,
  `PRESENT_AMT` int
) USING DELTA;

-- cur_claims.claims_registration_details_log in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_registration_details_log` (
  `claim_id` string,
  `line_no` int,
  `serial_no` int,
  `benefit_head` string,
  `diagnosis_code` string,
  `precedure_code` string,
  `diagnosis_desc` string,
  `precedure_desc` string,
  `service_code` string,
  `service_description` string,
  `service_type` string,
  `quantity` decimal(38,10),
  `reject_quantity` decimal(38,10),
  `reject_amount` decimal(38,10),
  `reject_reason` string,
  `reject_description` string,
  `primary_disease_condition_code_icd` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `replicationdatetime` timestamp,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `source_application` string,
  `cashless_reimbursement_status` string,
  `claim_decision_user` string,
  `billed_amount` int,
  `deduction_reasons` string
) USING DELTA;

-- cur_claims.claims_registration_details_log_hist in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_registration_details_log_hist` (
  `claim_id` string,
  `line_no` int,
  `benefit_head` string,
  `diagnosis_code` string,
  `precedure_code` string,
  `diagnosis_desc` string,
  `precedure_desc` string,
  `service_code` string,
  `service_description` string,
  `service_type` string,
  `quantity` decimal(38,10),
  `reject_quantity` decimal(38,10),
  `reject_amount` decimal(38,10),
  `reject_reason` string,
  `reject_description` string,
  `primary_disease_condition_code_icd` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `replicationdatetime` timestamp,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `source_application` string,
  `cashless_reimbursement_status` string,
  `deduction_reasons` string,
  `claim_decision_user` string,
  `billed_amount` int,
  `serial_no` int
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
