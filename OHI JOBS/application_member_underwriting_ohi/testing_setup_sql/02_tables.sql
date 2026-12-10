-- Sample setup for application_member_underwriting_ohi (jobs: application_member_underwriting_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `ID` string,
  `etl_update_date` timestamp,
  `CODE` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `APPLICATION_ID` string,
  `VERSION` bigint,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string,
  `POLICY_NUMBER` string,
  `CODE` string,
  `IND_LAST_APPROVED_VERSION` string,
  `UW_REMARK_MESSAGE` string,
  `STATUS` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `POLI_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string,
  `INSE_ID` string,
  `UW_SYSTEM_REMARKS` string,
  `UW_PRIVATE_REMARKS` string,
  `UW_SYSTEM_DECISION` string,
  `CREATION_DATE` timestamp,
  `LAST_UPDATED_DATE` timestamp,
  `base_id` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `EXCLUSION_TYPE_DESCR` string,
  `EXCLUSION_START_DATE` timestamp,
  `EXCLUSION_DESCR_DESCR` string,
  `EXCLUSION_TYPE` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_DR_UWDECISION_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_UWDECISION_BV` (
  `BASE_TABLE_ID` string,
  `is_deleted` string,
  `etl_update_date` timestamp,
  `ID` string,
  `UW_DECISION_TYPE` string,
  `UW_INTERIM_DECISION` string,
  `UW_FINAL_DECISION` string,
  `UW_CLINICAL_REQ_DESCR` string,
  `UW_CLINICAL_REQ` string,
  `UW_OTHER_REQ` string,
  `UW_COREASON` string,
  `UW_PUBLIC_COMMENT` string,
  `UW_DEC_REASON` string,
  `UW_ACC_REASON` string,
  `UW_NON_CLINICAL_REQ_DESCR` string,
  `UW_DECISION_TIME_STAMP` timestamp
) USING DELTA;

-- cur_sales.application_member_underwriting in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_member_underwriting` (
  `application_number` string,
  `member_no` string,
  `uw_system_remarks` string,
  `uw_private_remarks` string,
  `uw_system_decision` string,
  `uw_decision_type` string,
  `uw_interim_decision` string,
  `uw_final_decision` string,
  `uw_clinical_req_descr` string,
  `uw_clinical_req` string,
  `uw_other_req` string,
  `uw_coreason` string,
  `uw_public_comment` string,
  `uw_dec_reason` string,
  `uw_acc_reason` string,
  `uw_decision_timestamp` timestamp,
  `uw_non_clinical_req` string,
  `exclusion_type_descr` string,
  `exclusion_descr_descr` string,
  `permanent_exclusion` string,
  `day1_ped_exclution` string,
  `create_datetime_src` timestamp,
  `upd_datetime_src` timestamp,
  `deletion_status` string,
  `source_application` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp
) USING DELTA;

-- log_db.application_member_uw_ohi_incremental_id in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`application_member_uw_ohi_incremental_id` (
  `base_id` string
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

-- log_db.ohi_orchestrator in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (
  `last_load_date` timestamp,
  `active_flag` bigint,
  `t_schema_name` string,
  `t_table_name` string
) USING DELTA;
