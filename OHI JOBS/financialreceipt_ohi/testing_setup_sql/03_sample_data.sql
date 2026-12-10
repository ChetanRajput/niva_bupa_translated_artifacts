-- Sample setup for financialreceipt_ohi (jobs: financialreceipt_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (`APPLICATION_ID`, `TRANSACTION_DATE`, `RECEIPT_NUMBER`, `MODE_OF_PAYMENT_DESCR`, `PAN_NUMBER`, `AMOUNT`, `BANK_ACCOUNT_NUMBER`, `PAYMENT_BRANCH`, `CARD_NO`, `BUSINESS_TYPE`, `PAPER_REMITTANCE_CODE`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `RTF_DATE_TIME`, `CREATED_BY`, `is_deleted`, `ID`, `etl_update_date`, `CODE_TYPE`, `base_id`) VALUES
  ('1', TIMESTAMP'2026-12-01 11:00:00', 'RECEIPT_NUMBER_1', 'MODE_OF_PAYMENT_DESCR_1', 'PAN_NUMBER_1', '1', 'BANK_ACCOUNT_NUMBER_1', 'PAYMENT_BRANCH_1', 'CARD_NO_1', 'BUSINESS_TYPE_1', 'PAPER_REMITTANCE_CODE_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '01-12-26 11:00:00', '1', 'N', 'ID_1', TIMESTAMP'2026-12-01 11:00:00', 'BILL', 'base_id_1'),
  ('2', TIMESTAMP'2026-12-01 12:00:00', 'RECEIPT_NUMBER_2', 'MODE_OF_PAYMENT_DESCR_2', 'PAN_NUMBER_2', '2', 'BANK_ACCOUNT_NUMBER_2', 'PAYMENT_BRANCH_2', 'CARD_NO_2', 'BUSINESS_TYPE_2', 'PAPER_REMITTANCE_CODE_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '01-12-26 12:00:00', '2', 'N', 'ID_2', TIMESTAMP'2026-12-01 12:00:00', 'BILL', 'base_id_2'),
  ('3', TIMESTAMP'2026-12-01 13:00:00', 'RECEIPT_NUMBER_3', 'MODE_OF_PAYMENT_DESCR_3', 'PAN_NUMBER_3', '3', 'BANK_ACCOUNT_NUMBER_3', 'PAYMENT_BRANCH_3', 'CARD_NO_3', 'BUSINESS_TYPE_3', 'PAPER_REMITTANCE_CODE_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '01-12-26 13:00:00', '3', 'zz_other_3', 'ID_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`CODE`, `ID`, `APPLICATION_ID`, `is_deleted`, `POLICY_NUMBER`, `IND_LAST_APPROVED_VERSION`, `VERSION`, `etl_update_date`, `RENEWAL_VERSION`) VALUES
  ('CODE_1', '1', '1', 'N', 'POLICY_NUMBER_1', 'Y', 1, TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('CODE_2', '2', '2', 'N', 'POLICY_NUMBER_2', 'Y', 1, TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('CODE_3', '3', '3', 'zz_other_3', 'POLICY_NUMBER_3', 'zz_other_3', 903, TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_PAYMENTDETAILS_BV` (`PAID_BY`, `BASE_TABLE_ID`, `is_deleted`, `etl_update_date`) VALUES
  ('PAID_BY_1', '1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('PAID_BY_2', '2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('PAID_BY_3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('financialreceipt_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'financialreceipt', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'FIN_REGISTRATIONS_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'FIN_REGISTRATIONS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
