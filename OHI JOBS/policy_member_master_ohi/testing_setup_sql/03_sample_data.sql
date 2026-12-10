-- Sample setup for policy_member_master_ohi (jobs: policy_member_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_BASE_FINANCIAL_OBJECTS_BV` (`ID`, `is_deleted`, `transaction_id`) VALUES
  ('1', 'N', 'transaction_id_1'),
  ('2', 'N', 'transaction_id_2'),
  ('3', 'zz_other_3', 'transaction_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_FINANCIAL_TRANSACTIONS_BV` (`BFOB_ID`, `is_deleted`, `ID`) VALUES
  ('1', 'N', '1'),
  ('2', 'N', '2'),
  ('3', 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAILS_BV` (`INSURABLE_ENTITY_CODE`, `FTRN_ID`, `is_deleted`, `AMOUNT`, `ID`) VALUES
  ('INSURABLE_ENTITY_CODE_1', '1', 'N', 100, '1'),
  ('INSURABLE_ENTITY_CODE_2', '2', 'N', 200, '2'),
  ('INSURABLE_ENTITY_CODE_3', '3', 'zz_other_3', 300, '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAIL_PROC_DATA_BV` (`GENERAL_LEDGER_ACCOUNT`, `FTDL_ID`, `is_deleted`, `IND_INVOICE`) VALUES
  (90191080, '1', 'N', 'IND_INVOICE_1'),
  (61011010, '2', 'N', 'IND_INVOICE_2'),
  (903, '3', 'zz_other_3', 'IND_INVOICE_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_PROCESS_DATA_BV` (`POLICY_NUMBER`, `FIN_MESSAGE_ID`, `FTRN_ID`, `FIN_MESSAGE_HANDLED_DATETIME`, `is_deleted`) VALUES
  ('POLICY_NUMBER_1', '1', '1', TIMESTAMP'2026-12-01 11:00:00', 'N'),
  ('POLICY_NUMBER_2', '2', '2', TIMESTAMP'2026-12-01 12:00:00', 'N'),
  ('POLICY_NUMBER_3', '3', '3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`CODE`, `ID`, `is_deleted`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `etl_update_date`) VALUES
  ('1', '1', 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '2', 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (`CODE`, `ID`, `is_deleted`, `PRODUCT_ID`, `etl_update_date`) VALUES
  ('1', '1', 'N', 'PRODUCT_ID_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '2', 'N', 'PRODUCT_ID_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', '3', 'zz_other_3', 'PRODUCT_ID_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_INSURABLE_CLASSES_BV` (`ID`, `is_deleted`, `CODE`) VALUES
  ('1', 'N', '1'),
  ('2', 'N', '2'),
  ('3', 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_ALIASES_BV` (`CODE`, `ID`, `is_deleted`) VALUES
  ('BASE_SUM_INSURED', 1, 'N'),
  ('BASE_SUM_INSURED', 2, 'N'),
  ('903', 3, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (`AMOUNT`, `POEP_ID`, `PARA_ID`, `is_deleted`, `etl_update_date`, `START_DATE`, `ID`) VALUES
  (100, '1', 215689595, 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'ID_1'),
  (200, '2', 401034981, 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'ID_2'),
  (300, '3', 903, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'ID_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `CODE`, `POLICY_NUMBER`, `APPLICATION_ID`, `CREATION_DATE`, `POLICY_TERM`, `POLICY_SUB_STATUS`, `IND_LAST_APPROVED_VERSION`, `is_deleted`, `etl_update_date`, `VERSION`, `STATUS`, `RENEWAL_VERSION`, `base_id`) VALUES
  (1, '1', '63183794202500', '99999999999999', TIMESTAMP'2026-12-01 11:00:00', 'POLICY_TERM_1', 'POLICY_SUB_STATUS_1', 'Y', 'N', TIMESTAMP'2026-12-01 11:00:00', 'VERSION_1', 'APPROVED', 'RENEWAL_VERSION_1', 'base_id_1'),
  (2, '2', '63513541202600', '99999999999999', TIMESTAMP'2026-12-01 12:00:00', 'POLICY_TERM_2', 'POLICY_SUB_STATUS_2', 'Y', 'N', TIMESTAMP'2026-12-01 12:00:00', 'VERSION_2', 'APPROVED', 'RENEWAL_VERSION_2', 'base_id_2'),
  (3, '3', 'zz_other_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'POLICY_TERM_3', 'POLICY_SUB_STATUS_3', 'zz_other_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'VERSION_3', 'zz_other_3', 'RENEWAL_VERSION_3', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (`BASE_TABLE_ID`, `is_deleted`) VALUES
  (1, 'N'),
  (2, 'N'),
  (3, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (`BASE_TABLE_ID`, `AGENT_CODE`, `CHANNEL_CODE`, `START_DATE`, `END_DATE`, `is_deleted`) VALUES
  (1, 'AGENT_CODE_1', 'CHANNEL_CODE_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-10 11:02:40', 'N'),
  (2, 'AGENT_CODE_2', 'CHANNEL_CODE_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-10 11:02:40', 'N'),
  (3, 'AGENT_CODE_3', 'CHANNEL_CODE_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `RELA_ID_PERS`, `is_deleted`, `etl_update_date`) VALUES
  (1, '1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, '2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (`POLI_ID`, `START_DATE`, `END_DATE`, `is_deleted`, `etl_update_date`, `ID`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-10 11:02:40', 'N', TIMESTAMP'2026-12-01 11:00:00', 'ID_1'),
  (2, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-10 11:02:40', 'N', TIMESTAMP'2026-12-01 12:00:00', 'ID_2'),
  (3, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'ID_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`INSE_ID`, `ID`, `POLI_ID`, `AGE`, `is_deleted`, `TOTAL_UW_LOADING_PERCENTAGE`, `LAST_UPDATED_DATE`, `etl_update_date`, `START_DATE`, `END_DATE`, `ENPR_ID`, `POEN_ID`, `AMOUNT`, `POEP_ID`, `PARA_ID`) VALUES
  ('1', 1, 1, 100, 'N', 100, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'ENPR_ID_1', 'POEN_ID_1', 'AMOUNT_1', 'POEP_ID_1', 'PARA_ID_1'),
  ('2', 2, 2, 200, 'N', 200, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'ENPR_ID_2', 'POEN_ID_2', 'AMOUNT_2', 'POEP_ID_2', 'PARA_ID_2'),
  ('3', 3, 3, 300, 'zz_other_3', 300, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'ENPR_ID_3', 'POEN_ID_3', 'AMOUNT_3', 'POEP_ID_3', 'PARA_ID_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV` (`BASE_TABLE_ID`, `EXCLUSION_TYPE_DESCR`, `EXCLUSION_START_DATE`, `EXCLUSION_DESCR_DESCR`) VALUES
  (100, 'EXCLUSION_TYPE_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', 'EXCLUSION_DESCR_DESCR_1'),
  (200, 'EXCLUSION_TYPE_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', 'EXCLUSION_DESCR_DESCR_2'),
  (300, 'EXCLUSION_TYPE_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', 'EXCLUSION_DESCR_DESCR_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV` (`MBR_ENR_STATUS`, `REASON`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  ('MBR_ENR_STATUS_1', 'REASON_1', 1, 'N'),
  ('MBR_ENR_STATUS_2', 'REASON_2', 2, 'N'),
  ('MBR_ENR_STATUS_3', 'REASON_3', 3, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV` (`BASE_TABLE_ID`, `is_deleted`) VALUES
  (1, 'N'),
  (2, 'N'),
  (3, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`START_DATE`, `END_DATE`, `POEN_ID`, `is_deleted`, `ID`, `ENPR_ID`, `etl_update_date`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 1, 'N', '1', '1', TIMESTAMP'2026-12-01 11:00:00'),
  (TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 2, 'N', '2', '2', TIMESTAMP'2026-12-01 12:00:00'),
  (TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 3, 'zz_other_3', '3', '3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POL_ENROLL_INS_CLASSES_BV` (`START_DATE`, `POEN_ID`, `is_deleted`, `INSC_ID`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'N', '1'),
  (TIMESTAMP'2026-12-01 12:00:00', 2, 'N', '2'),
  (TIMESTAMP'2026-12-01 13:00:00', 3, 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESSES_BV` (`PINCODE_ADDRESS_DESCR`, `RELA_ID`, `is_deleted`, `ADTY_ID`) VALUES
  ('PINCODE_ADDRESS_DESCR_1', '1', 'N', 'ADTY_ID_1'),
  ('PINCODE_ADDRESS_DESCR_2', '2', 'N', 'ADTY_ID_2'),
  ('PINCODE_ADDRESS_DESCR_3', '3', 'zz_other_3', 'ADTY_ID_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESS_TYPES_BV` (`ID`, `CODE`, `is_deleted`) VALUES
  ('ID_1', 'CURRENT', 'N'),
  ('ID_2', '902', 'zz_other_2'),
  ('ID_3', '903', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`ID`, `FIRST_NAME`, `MIDDLE_NAME`, `GENDER`, `NAME`, `DATE_OF_BIRTH`, `CODE`, `is_deleted`, `PHONE_NUMBER_BUSINESS`, `PHONE_NUMBER_MOBILE`, `etl_update_date`) VALUES
  ('1', 'FIRST_NAME_1', 'MIDDLE_NAME_1', 'GENDER_1', 'NAME_1', TIMESTAMP'2026-12-01 11:00:00', '1', 'N', 'PHONE_NUMBER_BUSINESS_1', 'PHONE_NUMBER_MOBILE_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'FIRST_NAME_2', 'MIDDLE_NAME_2', 'GENDER_2', 'NAME_2', TIMESTAMP'2026-12-01 12:00:00', '2', 'N', 'PHONE_NUMBER_BUSINESS_2', 'PHONE_NUMBER_MOBILE_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'FIRST_NAME_3', 'MIDDLE_NAME_3', 'GENDER_3', 'NAME_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'zz_other_3', 'PHONE_NUMBER_BUSINESS_3', 'PHONE_NUMBER_MOBILE_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_member_master_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_member_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'FIN_FINANCIAL_TRANSACTIONS_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'FIN_TRANS_DETAILS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_policy_member_premium_incremental_id` (`transaction_id`) VALUES
  ('transaction_id_1'),
  ('transaction_id_2'),
  ('transaction_id_3');
