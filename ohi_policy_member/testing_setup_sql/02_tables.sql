-- Sample setup for ohi_policy_member (jobs: ohi_policy_member), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `CODE` decimal(38,10),
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.PAS_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`PAS_PRODUCTS_BV` (
  `DESCR` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_ENROLLMENT_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (
  `CODE` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_ENROLL_PRODUCT_DETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLL_PRODUCT_DETAILS_BV` (
  `ENPR_ID` string,
  `is_deleted` string,
  `PROD_ID` string
) USING DELTA;

-- OHI_POLICY.POL_PARAMETER_VALUES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (
  `AMOUNT` decimal(38,10),
  `POEP_ID` string,
  `PARA_ID` bigint,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `ID` decimal(38,10),
  `CODE` decimal(38,10),
  `POLICY_NUMBER` decimal(38,10),
  `APPLICATION_ID` decimal(38,10),
  `CREATION_DATE` timestamp,
  `POLICY_TERM` string,
  `POLICY_SUB_STATUS` string,
  `VERSION` string,
  `STATUS` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_COVERAGETYPE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `COVERAGE_TYPE_DESCR` string,
  `START_DATE` timestamp,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_AGENTDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (
  `BASE_TABLE_ID` decimal(38,10),
  `AGENT_CODE` string,
  `CHANNEL_CODE` string,
  `START_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV` (
  `CANC_EFFECTIVE_DATE` timestamp,
  `BASE_TABLE_ID` decimal(38,10),
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `POLI_ID` decimal(38,10),
  `RELA_ID_PERS` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_CONTR_PERIODS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (
  `POLI_ID` decimal(38,10),
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `INSE_ID` string,
  `POLI_ID` decimal(38,10),
  `AGE` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLL_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `ID` string,
  `POEN_ID` string,
  `is_deleted` string,
  `ENPR_ID` string
) USING DELTA;

-- OHI_POLICY.REL_ADDRESSES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESSES_BV` (
  `PINCODE_ADDRESS_DESCR` string,
  `START_DATE` timestamp,
  `ID` string,
  `RELA_ID` string,
  `is_deleted` string,
  `ADTY_ID` string
) USING DELTA;

-- OHI_POLICY.REL_ADDRESS_TYPES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESS_TYPES_BV` (
  `ID` string,
  `CODE` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.REL_RELATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (
  `ID` string,
  `FIRST_NAME` string,
  `MIDDLE_NAME` string,
  `GENDER` string,
  `NAME` string,
  `DATE_OF_BIRTH` timestamp,
  `OBJECT_VERSION_NUMBER` string,
  `CODE` decimal(38,10),
  `is_deleted` string,
  `PHONE_NUMBER_BUSINESS` string,
  `PHONE_NUMBER_MOBILE` string
) USING DELTA;

-- cur_ohi.ohi_policy_member in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_catalog`.`nivabupa_ohi_curated`.`ohi_policy_member` (
  `CODE` decimal(38,10),
  `POLICY_NUMBER` decimal(38,10),
  `APPLICATION_ID` decimal(38,10),
  `Application_Creation_Date` timestamp,
  `POLICY_TERM` string,
  `POLICY_STATUS` string,
  `MEMBER_ID` decimal(38,10),
  `MEMBER_FIRST_NAME` string,
  `MEMBER_MIDDLE_NAME` string,
  `MEMBER_LAST_NAME` string,
  `GENDER` string,
  `DOB` timestamp,
  `AGE` string,
  `PRODUCT_NAME` string,
  `AGENT_CODE` string,
  `CHANNEL` string,
  `Policy_END_DATE` timestamp,
  `Policy_START_DATE` timestamp,
  `Memb_Start_DT` timestamp,
  `Memb_End_DT` timestamp,
  `STATE` string,
  `PHONE_NUMBER_BUSINESS` string,
  `PHONE_NUMBER_MOBILE` string,
  `BASE_SI` decimal(38,10),
  `PA_SI` decimal(38,10),
  `POLICY_COVERAGE_TYPE` string,
  `LAST_REFRESH` timestamp,
  `new_product_name` string,
  `policy_cancellation_effective_date` timestamp,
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
