-- Sample setup for policy_member_premium_ohi (jobs: policy_member_premium_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_BASE_FINANCIAL_OBJECTS_BV` (`ID`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_FINANCIAL_TRANSACTIONS_BV` (`ID`, `is_deleted`, `IND_REVERSAL`, `etl_update_date`, `BFOB_ID`, `transaction_id`) VALUES
  ('1', 'N', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', 'transaction_id_1'),
  ('2', 'N', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', 'transaction_id_2'),
  ('3', 'zz_other_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'transaction_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAILS_BV` (`FTRN_ID`, `is_deleted`, `etl_update_date`, `ID`, `INSURABLE_ENTITY_CODE`, `COMPONENT_CODE`, `AMOUNT`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', 'INSURABLE_ENTITY_CODE_1', 'COMPONENT_CODE_1', 100),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', 'INSURABLE_ENTITY_CODE_2', 'COMPONENT_CODE_2', 200),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'INSURABLE_ENTITY_CODE_3', 'COMPONENT_CODE_3', 300);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAIL_PROC_DATA_BV` (`FTDL_ID`, `is_deleted`, `etl_update_date`, `GENERAL_LEDGER_ACCOUNT`, `IND_INVOICE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 90191080, 'IND_INVOICE_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 61011010, 'IND_INVOICE_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 903, 'IND_INVOICE_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_PROCESS_DATA_BV` (`FIN_MESSAGE_ID`, `FTRN_ID`, `is_deleted`, `TRANSACTION_CATEGORY`, `etl_update_date`, `POLICY_NUMBER`, `FIN_MESSAGE_HANDLED_DATETIME`, `POLICY_CODE`, `LAST_UPDATED_DATE`, `etl_create_date`) VALUES
  (1, '1', 'N', 'Unexpected selection by EMI calculation process', TIMESTAMP'2026-12-01 11:00:00', '1', TIMESTAMP'2026-12-10 14:23:42', 'POLICY_CODE_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, '2', 'N', 'Unexpected selection by EMI calculation process', TIMESTAMP'2026-12-01 12:00:00', '2', TIMESTAMP'2026-12-10 14:23:42', 'POLICY_CODE_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, '3', 'zz_other_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', TIMESTAMP'2001-01-04 00:00:00', 'POLICY_CODE_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`CODE`, `ID`, `is_deleted`) VALUES
  ('1', '1', 'N'),
  ('2', '2', 'N'),
  ('3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_INSURABLE_CLASSES_BV` (`CODE`, `ID`, `is_deleted`) VALUES
  ('1', '1', 'N'),
  ('2', '2', 'N'),
  ('3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `POLICY_NUMBER`, `STATUS`, `is_deleted`, `CODE`, `IND_LAST_APPROVED_VERSION`, `VERSION`, `OLDEST_MEMBER_ON_POLICY`, `ADULTS_COVERED`, `CHILD_COVERED`) VALUES
  ('1', '1', 'APPROVED', 'N', '1', 'Y', 1, '1', 100, 100),
  ('2', '2', 'APPROVED', 'N', '2', 'Y', 1, '2', 200, 200),
  ('3', '3', 'zz_other_3', 'zz_other_3', '3', 'zz_other_3', 903, '3', 300, 300);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (`POLI_ID`, `START_DATE`, `END_DATE`, `is_deleted`) VALUES
  ('1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-10 14:23:42', 'N'),
  ('2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-10 14:23:42', 'N'),
  ('3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`POLI_ID`, `INSE_ID`, `is_deleted`, `ID`, `START_DATE`, `END_DATE`, `ENPR_ID`, `POEN_ID`, `LAST_UPDATED_DATE`) VALUES
  ('1', '1', 'N', '1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'ENPR_ID_1', 'POEN_ID_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '2', 'N', '2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'ENPR_ID_2', 'POEN_ID_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', '3', 'zz_other_3', '3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'ENPR_ID_3', 'POEN_ID_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_MBRENROLLMENTSTAUS_BV` (`BASE_TABLE_ID`, `is_deleted`) VALUES
  ('1', 'N'),
  ('2', 'N'),
  ('3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`ID`, `START_DATE`, `END_DATE`, `ENPR_ID`, `POEN_ID`, `is_deleted`) VALUES
  ('ID_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'ENPR_ID_1', 'POEN_ID_1', 'N'),
  ('ID_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'ENPR_ID_2', 'POEN_ID_2', 'N'),
  ('ID_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'ENPR_ID_3', 'POEN_ID_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POL_ENROLL_INS_CLASSES_BV` (`POEN_ID`, `is_deleted`, `INSC_ID`) VALUES
  ('1', 'N', '1'),
  ('2', 'N', '2'),
  ('3', 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`CODE`, `is_deleted`) VALUES
  ('1', 'N'),
  ('2', 'N'),
  ('3', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_member_premium_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_member_premium', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'FIN_FINANCIAL_TRANSACTIONS_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'FIN_TRANS_DETAILS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
