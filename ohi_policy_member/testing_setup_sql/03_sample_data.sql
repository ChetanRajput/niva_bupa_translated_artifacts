-- Sample setup for ohi_policy_member (jobs: ohi_policy_member), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`CODE`, `ID`, `is_deleted`) VALUES
  (1, '1', 'N'),
  (2, '2', 'N'),
  (3, '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`PAS_PRODUCTS_BV` (`DESCR`, `ID`, `is_deleted`) VALUES
  ('DESCR_1', '1', 'N'),
  ('DESCR_2', '2', 'N'),
  ('DESCR_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (`CODE`, `ID`, `is_deleted`) VALUES
  ('CODE_1', '1', 'N'),
  ('CODE_2', '2', 'N'),
  ('CODE_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLL_PRODUCT_DETAILS_BV` (`ENPR_ID`, `is_deleted`, `PROD_ID`) VALUES
  ('1', 'N', '1'),
  ('2', 'N', '2'),
  ('3', 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (`AMOUNT`, `POEP_ID`, `PARA_ID`, `is_deleted`) VALUES
  (100, '1', 215689595, 'N'),
  (200, '2', 401034981, 'N'),
  (300, '3', 903, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `CODE`, `POLICY_NUMBER`, `APPLICATION_ID`, `CREATION_DATE`, `POLICY_TERM`, `POLICY_SUB_STATUS`, `VERSION`, `STATUS`, `is_deleted`) VALUES
  (1, 100, 100, 100, TIMESTAMP'2026-12-01 11:00:00', 'POLICY_TERM_1', 'POLICY_SUB_STATUS_1', 'VERSION_1', 'APPROVED', 'N'),
  (2, 200, 200, 200, TIMESTAMP'2026-12-01 12:00:00', 'POLICY_TERM_2', 'POLICY_SUB_STATUS_2', 'VERSION_2', 'APPROVED', 'N'),
  (3, 300, 300, 300, TIMESTAMP'2026-12-01 13:00:00', 'POLICY_TERM_3', 'POLICY_SUB_STATUS_3', 'VERSION_3', 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (`BASE_TABLE_ID`, `COVERAGE_TYPE_DESCR`, `START_DATE`, `ID`, `is_deleted`) VALUES
  (1, 'COVERAGE_TYPE_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', 'ID_1', 'N'),
  (2, 'COVERAGE_TYPE_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', 'ID_2', 'N'),
  (3, 'COVERAGE_TYPE_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', 'ID_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (`BASE_TABLE_ID`, `AGENT_CODE`, `CHANNEL_CODE`, `START_DATE`, `is_deleted`) VALUES
  (1, 'AGENT_CODE_1', 'CHANNEL_CODE_1', TIMESTAMP'2026-12-01 11:00:00', 'N'),
  (2, 'AGENT_CODE_2', 'CHANNEL_CODE_2', TIMESTAMP'2026-12-01 12:00:00', 'N'),
  (3, 'AGENT_CODE_3', 'CHANNEL_CODE_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV` (`CANC_EFFECTIVE_DATE`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'N'),
  (TIMESTAMP'2026-12-01 12:00:00', 2, 'N'),
  (TIMESTAMP'2026-12-01 13:00:00', 3, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `RELA_ID_PERS`, `is_deleted`) VALUES
  (1, '1', 'N'),
  (2, '2', 'N'),
  (3, '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (`POLI_ID`, `START_DATE`, `END_DATE`, `is_deleted`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'N'),
  (2, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'N'),
  (3, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`INSE_ID`, `POLI_ID`, `AGE`, `ID`, `is_deleted`) VALUES
  ('1', 1, 'AGE_1', '1', 'N'),
  ('2', 2, 'AGE_2', '2', 'N'),
  ('3', 3, 'AGE_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`START_DATE`, `END_DATE`, `ID`, `POEN_ID`, `is_deleted`, `ENPR_ID`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '1', '1', 'N', '1'),
  (TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '2', '2', 'N', '2'),
  (TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '3', '3', 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESSES_BV` (`PINCODE_ADDRESS_DESCR`, `START_DATE`, `ID`, `RELA_ID`, `is_deleted`, `ADTY_ID`) VALUES
  ('PINCODE_ADDRESS_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', 'ID_1', '1', 'N', 'ADTY_ID_1'),
  ('PINCODE_ADDRESS_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', 'ID_2', '2', 'N', 'ADTY_ID_2'),
  ('PINCODE_ADDRESS_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', 'ID_3', '3', 'zz_other_3', 'ADTY_ID_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESS_TYPES_BV` (`ID`, `CODE`, `is_deleted`) VALUES
  ('ID_1', 'CURRENT', 'N'),
  ('ID_2', 'CURRENT', 'N'),
  ('ID_3', 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`ID`, `FIRST_NAME`, `MIDDLE_NAME`, `GENDER`, `NAME`, `DATE_OF_BIRTH`, `OBJECT_VERSION_NUMBER`, `CODE`, `is_deleted`, `PHONE_NUMBER_BUSINESS`, `PHONE_NUMBER_MOBILE`) VALUES
  ('1', 'FIRST_NAME_1', 'MIDDLE_NAME_1', 'GENDER_1', 'NAME_1', TIMESTAMP'2026-12-01 11:00:00', 'OBJECT_VERSION_NUMBER_1', 1, 'N', 'PHONE_NUMBER_BUSINESS_1', 'PHONE_NUMBER_MOBILE_1'),
  ('2', 'FIRST_NAME_2', 'MIDDLE_NAME_2', 'GENDER_2', 'NAME_2', TIMESTAMP'2026-12-01 12:00:00', 'OBJECT_VERSION_NUMBER_2', 2, 'N', 'PHONE_NUMBER_BUSINESS_2', 'PHONE_NUMBER_MOBILE_2'),
  ('3', 'FIRST_NAME_3', 'MIDDLE_NAME_3', 'GENDER_3', 'NAME_3', TIMESTAMP'2026-12-01 13:00:00', 'OBJECT_VERSION_NUMBER_3', 3, 'zz_other_3', 'PHONE_NUMBER_BUSINESS_3', 'PHONE_NUMBER_MOBILE_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('ohi_policy_member', 'pid_1', 'root_pid_1', 'father_pid_1', 'ohi_policy_member', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
