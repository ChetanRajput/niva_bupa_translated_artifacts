-- Sample setup for ohi_login_data (jobs: ohi_login_data), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- OHI_POLICY.FIN_REGISTRATIONS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (
  `APPLICATION_ID` string,
  `MODE_OF_PAYMENT_DESCR` string,
  `AMOUNT` decimal(38,10),
  `CODE_TYPE` string,
  `is_deleted` string,
  `PAN_NUMBER` string,
  `BANK_ACCOUNT_NUMBER` string,
  `LAST_UPDATED_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.OHI_INSURABLE_ENTITIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (
  `CODE` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.OHI_MESSAGES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_MESSAGES_BV` (
  `MESSAGE` string,
  `ID` string,
  `SEVERITY` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_AGENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_AGENTS_BV` (
  `FIRST_NAME` string,
  `MIDDLE_NAME` string,
  `CODE` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (
  `CURRENT_QC_BUCKET_DESCR` string,
  `PREVIOUS_BUCKET_DESCR` string,
  `POLICY_GID` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV` (
  `BASE_TABLE_ID` string,
  `RAISE_REMARKS` string,
  `RAISE_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV` (
  `TIMESTAMP` timestamp,
  `TURNAROUND_TIME` timestamp,
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_ENROLLMENT_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (
  `PRODUCT_ID` string,
  `ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (
  `RENEWAL_VERSION` string,
  `APPLICATION_ID` string,
  `is_deleted` string,
  `VERSION` decimal(38,10),
  `STATUS` string,
  `ID` string,
  `CODE` decimal(38,10),
  `GID` string,
  `ADULTS_COVERED` decimal(38,10),
  `CHILD_COVERED` decimal(38,10),
  `PLAN_NAME` string,
  `OLDEST_MEMBER_ON_POLICY` string,
  `PREMIUM_AMOUNT` decimal(38,10),
  `TOTAL_PREM_INC_PED` decimal(38,10),
  `PAYMENT_AMOUNT` decimal(38,10),
  `CURRENT_POLICY_HOLDER` string,
  `UW_CALC_PREMIUM_AMOUNT` decimal(38,10),
  `SOURCING_PREMIUM_AMOUNT` decimal(38,10),
  `INWARD_PREMIUM` string,
  `DIFFERENCE_PREMIUM_UWAMOUNT` decimal(38,10),
  `EXGRATIA_AMOUNT` decimal(38,10),
  `UW_REMARK_MESSAGE` string,
  `CREATION_DATE` timestamp,
  `PORTABILITY_OPTED_DESCR` string,
  `SOURCE_DESCR` string,
  `STRAIGHT_THROUGH_PROCESSING_DESCR` string,
  `POLICY_TERM` string,
  `ZONE_DESCR` string,
  `CHANNEL_DESCR` string,
  `ROOM_RENT_MODIFICATION_DESCR` string,
  `ROOM_RENT_MODIFICATION` string,
  `POLICY_SUB_STATUS` string,
  `IS_ACH_SIOPTED_DESCR` string,
  `DOCTOR_DISCOUNT_DESCR` string,
  `GENERATE_POLICY_KIT_DESCR` string,
  `STAFF_DISCOUNT_DESCR` string,
  `POLICY_TRANSACTION_TYPE_DESCR` string,
  `GST_WAIVER_OPTED_DESCR` string,
  `PROCESS_TYPE_DESCR` string,
  `IS_NRI_OCI_DESCR` string,
  `PORT_TYPE_DESCR` string,
  `IS_PEP_POLICY_DESCR` string,
  `RULE_ENGINE_REFERRED_DESCR` string,
  `POLICY_FREQUENCY_DESCR` string,
  `POLICY_TYPE_OF_INSURANCE_DESCR` string,
  `PPMCDISCOUNT_DESCR` string,
  `NRIDISCOUNT_DESCR` string,
  `IS_GOOD_PORT_DESCR` string,
  `BRANCH_DESCR` string,
  `LOYALITY_OPTION` string,
  `EPOLICY_CONSENT` string,
  `TYPE` string,
  `CCS_APPLICATION_REF_NUM` string,
  `POLICY_NUMBER` string,
  `LAST_UPDATED_DATE` timestamp
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_COVERAGETYPE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (
  `BASE_TABLE_ID` string,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `COVERAGE_TYPE_DESCR` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV` (
  `BASE_TABLE_ID` string,
  `START_DATE` timestamp,
  `POLICY_SETTLEMENT_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_AGENTDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (
  `BASE_TABLE_ID` string,
  `START_DATE` timestamp,
  `AGENT_CODE` string,
  `AM_RM_CODE` string,
  `AM_RM_NAME` string,
  `TELESALES_CODE` string,
  `TELESALES_NAME` string,
  `END_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_BANCADETAIL_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV` (
  `BASE_TABLE_ID` string,
  `START_DATE` timestamp,
  `AGENT_CODE` string,
  `LG_CODE` string,
  `LG_NAME` string,
  `SP_CODE` string,
  `SP_NAME` string,
  `BRANCH_NAME` string,
  `BRANCH_CODE` string,
  `BANK_CUSTOMER_ID` string,
  `END_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_EMIRECORD_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_EMIRECORD_BV` (
  `EMI_PROVIDER_NAME` string,
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_NOMINEEDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_NOMINEEDETAILS_BV` (
  `NOMINEE_NAME` string,
  `NOMINEE_RELATIONSHIP` string,
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV` (
  `REASON_FOR_CANCELLATION` string,
  `CANC_EFFECTIVE_DATE` timestamp,
  `BASE_TABLE_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICYHOLDERS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (
  `RELA_ID_PERS` string,
  `is_deleted` string,
  `POLI_ID` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_CONTR_PERIODS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (
  `POLI_ID` string,
  `START_DATE` timestamp,
  `END_DATE` timestamp,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLLMENTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (
  `POLI_ID` string,
  `AGE` string,
  `INSE_ID` string,
  `is_deleted` string,
  `DAY_1_PED_LOADING_AMOUNT` decimal(38,10),
  `ID` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_ENROLL_PRODUCTS_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (
  `POEN_ID` string,
  `is_deleted` string,
  `ENPR_ID` string
) USING DELTA;

-- OHI_POLICY.POL_POLICY_MESSAGES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_MESSAGES_BV` (
  `POLI_ID` string,
  `LAST_UPDATED_DATE` timestamp,
  `MESS_ID` string,
  `is_deleted` string
) USING DELTA;

-- OHI_POLICY.REL_ADDRESSES_BV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESSES_BV` (
  `CITY` string,
  `PINCODE_ADDRESS_DESCR` string,
  `PINCODE_ADDRESS` string,
  `RELA_ID` string,
  `is_deleted` string,
  `END_DATE` timestamp,
  `ADTY_ID` string,
  `START_DATE` timestamp,
  `ID` string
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
  `PHONE_NUMBER_BUSINESS` string,
  `PHONE_NUMBER_MOBILE` string,
  `EMAIL_ADDRESS_1` string,
  `CITIZENSHIP_COUNTRY_DESCR` string,
  `FIRST_NAME` string,
  `NAME` string,
  `is_deleted` string,
  `DATE_OF_BIRTH` timestamp,
  `CODE` string
) USING DELTA;

-- cur_mdm_master.channel_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`channel_master` (
  `sub_channel_id` string,
  `channel_name` string,
  `sub_channel_name` string
) USING DELTA;

-- cur_mdm_master.employee_master in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`employee_master` (
  `employee_code` string,
  `sub_channel_id` string
) USING DELTA;

-- cur_ohi.ohi_login_data in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_ohi_catalog`.`nivabupa_ohi_curated`.`ohi_login_data` (
  `CODE` decimal(38,10),
  `POLICY_NUMBER` string,
  `IND_LAST_APPROVED_VERSION` string,
  `OLDEST_MEMBER_ON_POLICY` string,
  `PLAN_NAME` string,
  `LAST_UPDATED_DATE` timestamp,
  `AGENT_CODE` string,
  `AM_RM_CODE` string,
  `AM_RM_NAME` string,
  `TELESALES_CODE` string,
  `TELESALES_NAME` string,
  `Agent_NAME` string,
  `LG_CODE` string,
  `LG_NAME` string,
  `SP_CODE` string,
  `SP_NAME` string,
  `Banca_Branch` string,
  `Banca_Branch_CODE` string,
  `BANK_CUSTOMER_ID` string,
  `POLICY_SETTLEMENT_DATE` timestamp,
  `LOYALITY_OPTION` string,
  `EPOLICY_CONSENT` string,
  `Policy_END_DATE` timestamp,
  `Policy_START_DATE` timestamp,
  `BASE_TABLE_ID` string,
  `COVERAGETYPE_END_DATE` string,
  `COVERAGETYPE_START_DATE` timestamp,
  `COVERAGETYPE` string,
  `BRANCH_DESCR` string,
  `Application_Creation_Date` timestamp,
  `NRIDISCOUNT_DESCR` string,
  `IS_GOOD_PORT_DESCR` string,
  `CHANNEL_DESCR` string,
  `ROOM_RENT_MODIFICATION_DESCR` string,
  `ROOM_RENT_MODIFICATION` string,
  `ZONE_DESCR` string,
  `PORTABILITY_OPTED_DESCR` string,
  `SOURCE_DESCR` string,
  `STRAIGHT_THROUGH_PROCESSING_DESCR` string,
  `POLICY_TERM` string,
  `IS_ACH_SIOPTED_DESCR` string,
  `DOCTOR_DISCOUNT_DESCR` string,
  `GENERATE_POLICY_KIT_DESCR` string,
  `STAFF_DISCOUNT_DESCR` string,
  `POLICY_TRANSACTION_TYPE_DESCR` string,
  `GST_WAIVER_OPTED_DESCR` string,
  `PROCESS_TYPE_DESCR` string,
  `POLICY_SUB_STATUS` string,
  `IS_NRI_OCI_DESCR` string,
  `PORT_TYPE_DESCR` string,
  `IS_PEP_POLICY_DESCR` string,
  `RULE_ENGINE_REFERRED_DESCR` string,
  `POLICY_FREQUENCY_DESCR` string,
  `POLICY_TYPE_OF_INSURANCE_DESCR` string,
  `PPMCDISCOUNT_DESCR` string,
  `STATUS` string,
  `VERSION` decimal(38,10),
  `TYPE` string,
  `CHILD_COVERED` decimal(38,10),
  `APPLICATION_ID` string,
  `ADULTS_COVERED` decimal(38,10),
  `CCS_APPLICATION_REF_NUM` string,
  `PAYMENT_AMOUNT` decimal(38,10),
  `TOTAL_PREM_INC_PED` decimal(38,10),
  `PREMIUM_AMOUNT` decimal(38,10),
  `CURRENT_POLICY_HOLDER` string,
  `OLDEST_MEMBER_AGE` string,
  `OLDEST_MEMBER_FIRST_NAME` string,
  `OLDEST_MEMBER_DOB` timestamp,
  `POLICYHOLDER_DOB` timestamp,
  `POLICYHOLDER_CITY` string,
  `POLICYHOLDER_STATE` string,
  `PH_PHONE` string,
  `PH_MOBILE` string,
  `PH_EMAIL` string,
  `CUST_NAME` string,
  `FINAL_PREMIUM_AMOUNT` decimal(38,10),
  `SOURCING_PREMIUM_AMOUNT` decimal(38,10),
  `INWARD_PREMIUM` string,
  `CURRENT_QC_BUCKET_DESCR` string,
  `PREVIOUS_BUCKET_DESCR` string,
  `CURRENT_QC_BUCKET_TIME` timestamp,
  `QC_TAT` string,
  `UW_REMARK_MESSAGE` string,
  `EMI_PROVIDER_NAME` string,
  `MESSAGE` string,
  `RAISE_REMARKS` string,
  `DAY_1_PED_LOADING_AMOUNT` decimal(38,10),
  `PROPOSER_CITIZENSHIP_COUNTRY` string,
  `Short_Excess_AMT` decimal(38,10),
  `EXGRATIA_AMOUNT` decimal(38,10),
  `REASON_FOR_CANCELLATION` string,
  `FIN_TAB_AMT` string,
  `CANC_EFFECTIVE_DATE` timestamp,
  `channel_name` string,
  `sub_channel_name` string,
  `LAST_REFRESH` timestamp,
  `PINCODE_ADDRESS` string,
  `PAN_NUMBER` string,
  `BANK_ACCOUNT_NUMBER` string,
  `PRODUCT_CODE` string,
  `NOMINEE_NAME` string,
  `NOMINEE_RELATIONSHIP` string,
  `MODE_OF_PAYMENT` string,
  `LAST_UPDATED_DATE_AND_TIME` timestamp
) USING DELTA;

-- cur_sales.agent_to_channel_temp in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`agent_to_channel_temp` (
  `agent_code` string,
  `sub_channel_id` string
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
