-- Sample setup for claims_processing_detail (jobs: claims_processing_detail, claims_processing_detail_maximus, claims_processing_detail_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.CL_CLM_HIST_LINE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_HIST_LINE` (
  `DISC_AMT` decimal(38,10),
  `ADJ_AMT` decimal(38,10),
  `STATUS` string,
  `PAY_DATE` timestamp,
  `VOU_NO` string,
  `LINE_NO` int,
  `PROV_CODE` string,
  `PATIENT_NO` string,
  `CLAIM_TYPE` string,
  `CONT_NO` string,
  `CONT_YYMM` string,
  `MBR_NO` string,
  `PREAUTH_ID` decimal(38,10),
  `SUBMIT_BY` string,
  `UPD_DATE` timestamp,
  `PRESENT_AMT` decimal(38,10),
  `UPD_USER` string,
  `REPLICATIONDATETIME` timestamp,
  `CRT_DATE` timestamp,
  `BEN_HEAD` string,
  `ADM_DATE` timestamp,
  `DSC_DATE` timestamp,
  `RCV_DATE` timestamp,
  `REJ_REASON` string,
  `BATCH_ID` string,
  `NOTES` string,
  `SERV_TYPE` string,
  `PROCESS_DATE` timestamp
) USING DELTA;

-- MAXIMUS.CL_CLM_TXN_VOU in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_TXN_VOU` (
  `SERIAL_NO` string,
  `VOU_NO` string
) USING DELTA;

-- PHOENIX.CL_CLM_HIST_LINE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_HIST_LINE` (
  `DISC_AMT` decimal(38,10),
  `ADJ_AMT` decimal(38,10),
  `STATUS` string,
  `PAY_DATE` timestamp,
  `VOU_NO` string,
  `LINE_NO` int,
  `PROV_CODE` string,
  `PATIENT_NO` string,
  `CLAIM_TYPE` string,
  `CONT_NO` string,
  `CONT_YYMM` string,
  `MBR_NO` string,
  `PREAUTH_ID` decimal(38,10),
  `SUBMIT_BY` string,
  `UPD_DATE` timestamp,
  `PRESENT_AMT` decimal(38,10),
  `UPD_USER` string,
  `REPLICATIONDATETIME` timestamp,
  `CRT_DATE` timestamp,
  `BEN_HEAD` string,
  `ADM_DATE` timestamp,
  `DSC_DATE` timestamp,
  `RCV_DATE` timestamp,
  `REJ_REASON` string,
  `BATCH_ID` string,
  `NOTES` string,
  `SERV_TYPE` string,
  `PROCESS_DATE` timestamp
) USING DELTA;

-- PHOENIX.CL_CLM_TXN_VOU in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_TXN_VOU` (
  `SERIAL_NO` string,
  `VOU_NO` string
) USING DELTA;

-- cur_claims.claims_processing_detail in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_processing_detail` (
  `deletion_status` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `source_application` string,
  `discount_to_insurer` decimal(38,10),
  `final_approved_amount` decimal(38,10),
  `cashless_reimbursement_status` string,
  `claim_settlement_date` timestamp,
  `claim_id` string,
  `line_no` string,
  `provider_id` string,
  `patient_id` string,
  `claim_type` string,
  `cont_no` string,
  `cont_yymm` string,
  `mbr_no` string,
  `preauth_id` decimal(38,10),
  `cashless_flag` string,
  `last_amend_date` timestamp,
  `billed_amount` decimal(38,10),
  `claim_decision_user` string,
  `replicationdatetime` timestamp,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `benefit_head` string,
  `admission_date` timestamp,
  `discharge_date` timestamp,
  `claim_reported_date` timestamp,
  `deduction_reasons` string,
  `batch_id` string,
  `claim_note` string,
  `service_type` string,
  `process_date` timestamp,
  `non_paybles` string,
  `deduction_code` string
) USING DELTA;

-- cur_claims.claims_processing_detail_hist in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_processing_detail_hist` (
  `claim_id` string,
  `line_no` string,
  `claim_type` string,
  `cont_no` string,
  `cont_yymm` string,
  `mbr_no` string,
  `preauth_id` decimal(38,10),
  `cashless_flag` string,
  `discount_to_insurer` decimal(38,10),
  `non_paybles` string,
  `final_approved_amount` decimal(38,10),
  `cashless_reimbursement_status` string,
  `claim_settlement_date` timestamp,
  `provider_id` string,
  `patient_id` string,
  `last_amend_date` timestamp,
  `billed_amount` decimal(38,10),
  `deduction_reasons` string,
  `claim_decision_user` string,
  `replicationdatetime` timestamp,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `source_application` string,
  `benefit_head` string,
  `admission_date` timestamp,
  `discharge_date` timestamp,
  `deduction_code` string,
  `claim_reported_date` timestamp,
  `batch_id` string,
  `claim_note` string,
  `service_type` string,
  `process_date` timestamp
) USING DELTA;

-- log_db.control_prod in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (
  `job_name` string,
  `table_name` string,
  `status` string,
  `created_date` timestamp,
  `modified_date` timestamp,
  `root_pid` string,
  `pid` string,
  `father_pid` string,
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
