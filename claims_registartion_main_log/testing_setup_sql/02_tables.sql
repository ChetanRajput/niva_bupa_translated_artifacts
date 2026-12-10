-- Sample setup for claims_registartion_main_log (jobs: claims_registartion_main_log, claims_registartion_maximus_log, claims_registartion_phoenix_log), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.CA_PREAUTH_EPISODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CA_PREAUTH_EPISODE` (
  `PREAUTH_ID` decimal(38,10),
  `DISCHARGE_DATE` timestamp
) USING DELTA;

-- MAXIMUS.CL_CLAIM_TRACKER in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLAIM_TRACKER` (
  `VOU_NO` decimal(38,10),
  `CLAIMED_AMOUNT` decimal(38,10),
  `CLAIM_INTIMATION_DATE` timestamp,
  `REOPEN_STATUS` string,
  `PAST_MED_HIST` string,
  `CHEQUE_DISPATCH_DATE` timestamp,
  `CHEQUE_HANDOVER_DATE` timestamp,
  `DOC_RECEPT_DATE` timestamp,
  `COMP_DOC_RECEPT_DATE` timestamp,
  `CLAIM_PUTUP_DATE` decimal(38,10),
  `FINAL_RESPONSE_DATE` timestamp,
  `REOPENING_DATE` timestamp,
  `DECISION_AFTERREOPEN_DATE` timestamp,
  `PAID_AMT_AFTERREOPEN` string,
  `ACK_SENT_DATE` timestamp,
  `PAYMENT_AFTERREOPEN_DATE` timestamp,
  `APP_AMT_AFTERREOPEN` string
) USING DELTA;

-- MAXIMUS.CL_CLM_TXN_VOU in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_TXN_VOU` (
  `VOU_NO` string,
  `PROV_CODE` string,
  `SERIAL_NO` int,
  `PATIENT_NO` string,
  `CLAIM_TYPE` string,
  `LINE_OF_TREATMENT` string,
  `ADM_DATE` timestamp,
  `DIAG_NOTE` string,
  `PCSCODE1` string,
  `CONT_NO` string,
  `MBR_NO` string,
  `MAIN_CLAIM_NO` string,
  `DIAG_CODE` string,
  `DIAG_CODE2` string,
  `DIAG_CODE3` string,
  `PROC_CODE` string,
  `PROC_CODE2` string,
  `REPLICATIONDATETIME` timestamp,
  `PREAUTH_ID` decimal(38,10),
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp,
  `SUBMIT_BY` string,
  `BATCH_ID` string,
  `RCV_DATE` timestamp,
  `NOTES` string,
  `DSC_DATE` timestamp,
  `APPROVER` string,
  `PREPOST_IND` string,
  `FIRST_DIAG_DATE` timestamp,
  `TD_NAME` string
) USING DELTA;

-- MAXIMUS.CL_CLM_WDMS_WORKITEM_MAPPING in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_WDMS_WORKITEM_MAPPING` (
  `WDMS_WORKITEM_ID` string
) USING DELTA;

-- MAXIMUS.CL_TRACKER_WRK in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_TRACKER_WRK` (
  `AV_SI` string,
  `VOU_NO` string
) USING DELTA;

-- MAXIMUS.CL_TRACKER_WRK_NEW in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_TRACKER_WRK_NEW` (
  `AV_SI` string,
  `VOU_NO` string
) USING DELTA;

-- MAXIMUS.CL_TRACKER_WRK_TOTAL in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_TRACKER_WRK_TOTAL` (
  `AV_SI` string,
  `VOU_NO` string
) USING DELTA;

-- MAXIMUS.CT_CALL in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CT_CALL` (
  `CONT_NO` string,
  `MBR_NO` string,
  `CONT_YYMM` string,
  `CALL_ID` string,
  `PATIENT_NAME` string
) USING DELTA;

-- MAXIMUS.DB_DISABILITY in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`DB_DISABILITY` (
  `DIS_CODE` string,
  `EDESC` string
) USING DELTA;

-- MAXIMUS.FI_AGENCY_MASTER in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`FI_AGENCY_MASTER` (
  `AGENCY_NAME` string,
  `AGENCY_ID` string
) USING DELTA;

-- MAXIMUS.FI_FRA_IND_DETAIL in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`FI_FRA_IND_DETAIL` (
  `INTIMATION_DATE` timestamp,
  `REPORT_SHARING_DATE` timestamp,
  `FRAUD_STATUS` string,
  `ASSIGN_TO` string,
  `VOU_NO` string
) USING DELTA;

-- MAXIMUS.SY_SYS_CODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE` (
  `EDESC` string,
  `SYS_TYPE` string,
  `SYS_CODE` string
) USING DELTA;

-- PHOENIX.CA_PREAUTH_EPISODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CA_PREAUTH_EPISODE` (
  `PREAUTH_ID` decimal(38,10),
  `DISCHARGE_DATE` timestamp
) USING DELTA;

-- PHOENIX.CL_CLAIM_TRACKER in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLAIM_TRACKER` (
  `VOU_NO` decimal(38,10),
  `CLAIMED_AMOUNT` decimal(38,10),
  `CLAIM_INTIMATION_DATE` timestamp,
  `REOPEN_STATUS` string,
  `PAST_MED_HIST` string,
  `CHEQUE_DISPATCH_DATE` timestamp,
  `CHEQUE_HANDOVER_DATE` timestamp,
  `DOC_RECEPT_DATE` timestamp,
  `COMP_DOC_RECEPT_DATE` timestamp,
  `CLAIM_PUTUP_DATE` decimal(38,10),
  `FINAL_RESPONSE_DATE` timestamp,
  `REOPENING_DATE` timestamp,
  `DECISION_AFTERREOPEN_DATE` timestamp,
  `PAID_AMT_AFTERREOPEN` string,
  `ACK_SENT_DATE` timestamp,
  `PAYMENT_AFTERREOPEN_DATE` timestamp,
  `APP_AMT_AFTERREOPEN` string
) USING DELTA;

-- PHOENIX.CL_CLM_TXN_VOU in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_TXN_VOU` (
  `VOU_NO` string,
  `PROV_CODE` string,
  `SERIAL_NO` int,
  `PATIENT_NO` string,
  `CLAIM_TYPE` string,
  `LINE_OF_TREATMENT` string,
  `ADM_DATE` timestamp,
  `DIAG_NOTE` string,
  `PCSCODE1` string,
  `CONT_NO` string,
  `MBR_NO` string,
  `MAIN_CLAIM_NO` string,
  `DIAG_CODE` string,
  `DIAG_CODE2` string,
  `DIAG_CODE3` string,
  `PROC_CODE` string,
  `PROC_CODE2` string,
  `REPLICATIONDATETIME` timestamp,
  `PREAUTH_ID` decimal(38,10),
  `CRT_DATE` timestamp,
  `UPD_DATE` timestamp,
  `SUBMIT_BY` string,
  `BATCH_ID` string,
  `RCV_DATE` timestamp,
  `NOTES` string,
  `DSC_DATE` timestamp,
  `APPROVER` string,
  `PREPOST_IND` string,
  `FIRST_DIAG_DATE` timestamp,
  `TD_NAME` string
) USING DELTA;

-- PHOENIX.CT_CALL in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CT_CALL` (
  `CONT_NO` string,
  `MBR_NO` string,
  `CONT_YYMM` string,
  `CALL_ID` string,
  `PATIENT_NAME` string
) USING DELTA;

-- PHOENIX.DB_DISABILITY in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`DB_DISABILITY` (
  `DIS_CODE` string,
  `EDESC` string
) USING DELTA;

-- PHOENIX.FI_FRA_IND_DETAIL in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`FI_FRA_IND_DETAIL` (
  `INTIMATION_DATE` timestamp,
  `REPORT_SHARING_DATE` timestamp,
  `FRAUD_STATUS` string,
  `ASSIGN_TO` string,
  `VOU_NO` string
) USING DELTA;

-- PHOENIX.SY_SYS_CODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`SY_SYS_CODE` (
  `EDESC` string,
  `SYS_TYPE` string,
  `SYS_CODE` string
) USING DELTA;

-- WDMS.W_CLM_EXT_TABLE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_wdms_catalog`.`nivabupa_wdms_raw`.`W_CLM_EXT_TABLE` (
  `W_CLM_WINAME` string,
  `M_CLAIM_ID` string,
  `W_CLM_WEBSITE_UNIQUE_ID` string,
  `W_CLM_SOURCE` string
) USING DELTA;

-- cur_claims.claims_registrations_log in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_registrations_log` (
  `claim_id` string,
  `provider_id` string,
  `patient_id` string,
  `patient_name` string,
  `claim_type` string,
  `treatment_type` string,
  `claim_intimation_date` timestamp,
  `admission_date` timestamp,
  `proposed_discharge_date` timestamp,
  `primary_disease_condition` string,
  `icd_description` string,
  `claimed_amount` decimal(38,10),
  `cont_no` string,
  `preauth_id` string,
  `cashless_flag` string,
  `lob` string,
  `main_claim_number` string,
  `primary_disease_condition_code_icd` string,
  `secondary_disease_condition_code_icd` string,
  `tertiary_disease_condition_code_icd` string,
  `primary_procedure_code` string,
  `secondary_procedure_code` string,
  `sr_number` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `replicationdatetime` timestamp,
  `mbr_no` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `source_application` string,
  `batch_id` string,
  `claim_reported_date` timestamp,
  `claim_note` string,
  `reopen_status` string,
  `reopen_status_desc` string,
  `cheque_dispatch_date` timestamp,
  `cheque_handover_date` timestamp,
  `doc_received_date` timestamp,
  `comp_doc_received_date` timestamp,
  `claim_putup_date` decimal(38,10),
  `debit_date` timestamp,
  `reopen_date` timestamp,
  `decision_date_after_reopen` timestamp,
  `paid_amount_after_reopening` decimal(38,10),
  `acknowledge_date` timestamp,
  `payment_after_reopen_date` timestamp,
  `approved_amt_after_reopen` decimal(38,10),
  `debit_note_submission` timestamp,
  `debit_note_number` decimal(38,10),
  `discharge_date` timestamp,
  `claim_approver` string,
  `investigation_start_date` timestamp,
  `investigation_end_date` timestamp,
  `investigator_name` string,
  `fraud_status` string,
  `pre_post_indicator` string,
  `av_si` decimal(38,10),
  `first_diagnosis_date` timestamp,
  `procedure_code` string,
  `procedure_code2` string,
  `past_medical_history` string,
  `procedure_description` string,
  `procedure_description2` string,
  `online_claim_id` string,
  `workitem_id` string,
  `treatment_doctor_name` string,
  `serial_no` int,
  `w_clm_website_unique_id` string
) USING DELTA;

-- cur_claims.claims_registrations_log_hist in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`.`claims_registrations_log_hist` (
  `claim_id` string,
  `provider_id` string,
  `patient_id` string,
  `patient_name` string,
  `claim_type` string,
  `treatment_type` string,
  `claim_intimation_date` timestamp,
  `admission_date` timestamp,
  `proposed_discharge_date` timestamp,
  `primary_disease_condition` string,
  `icd_description` string,
  `claimed_amount` decimal(38,10),
  `cont_no` string,
  `preauth_id` string,
  `cashless_flag` string,
  `lob` string,
  `main_claim_number` string,
  `primary_disease_condition_code_icd` string,
  `secondary_disease_condition_code_icd` string,
  `tertiary_disease_condition_code_icd` string,
  `primary_procedure_code` string,
  `secondary_procedure_code` string,
  `sr_number` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `replicationdatetime` timestamp,
  `mbr_no` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `source_application` string,
  `batch_id` string,
  `claim_reported_date` timestamp,
  `claim_note` string,
  `reopen_status` string,
  `reopen_status_desc` string,
  `cheque_dispatch_date` timestamp,
  `cheque_handover_date` timestamp,
  `doc_received_date` timestamp,
  `comp_doc_received_date` timestamp,
  `debit_date` timestamp,
  `reopen_date` timestamp,
  `paid_amount_after_reopening` decimal(38,10),
  `acknowledge_date` timestamp,
  `debit_note_submission` timestamp,
  `debit_note_number` decimal(38,10),
  `payment_after_reopen_date` timestamp,
  `discharge_date` timestamp,
  `decision_date_after_reopen` timestamp,
  `approved_amt_after_reopen` decimal(38,10),
  `claim_putup_date` decimal(38,10),
  `claim_approver` string,
  `investigation_start_date` timestamp,
  `investigation_end_date` timestamp,
  `investigator_name` string,
  `fraud_status` string,
  `pre_post_indicator` string,
  `av_si` string,
  `past_medical_history` string,
  `first_diagnosis_date` timestamp,
  `procedure_code` string,
  `procedure_code2` string,
  `procedure_description` string,
  `procedure_description2` string,
  `w_clm_website_unique_id` string,
  `online_claim_id` string,
  `workitem_id` string,
  `treatment_doctor_name` string,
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

-- log_db.rejected_records in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`rejected_records` (
  `rejection_id` decimal(38,10)
) USING DELTA;
