-- Sample setup for claims_payment (jobs: claims_payment, claims_payment_maximus, claims_payment_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_PAYMENT_SETTING` (`CLM_BANK_HOLDER_NAME`, `CLM_PAY_METHOD`, `VOU_NO`) VALUES
  ('CLM_BANK_HOLDER_NAME_1', 'CLM_PAY_METHOD_1', '1'),
  ('CLM_BANK_HOLDER_NAME_2', 'CLM_PAY_METHOD_2', '2'),
  ('CLM_BANK_HOLDER_NAME_3', 'CLM_PAY_METHOD_3', '3');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_PAY_DTL` (`PAY_AMT`, `PAY_DATE`, `VOU_NO`, `CHQ_NO`, `SEQ_NO`, `PAY_DESC`, `BATCH_ID`, `SUBMIT_BY`, `REPLICATIONDATETIME`, `CRT_DATE`, `UPD_DATE`, `PAY_METHOD`, `PAY_TYPE`) VALUES
  (100, TIMESTAMP'2026-12-01 11:00:00', '1', 'CHQ_NO_1', 1, 'PAY_DESC_1', 1, 'P', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '1', '1'),
  (200, TIMESTAMP'2026-12-01 12:00:00', '2', 'CHQ_NO_2', 2, 'PAY_DESC_2', 2, 'M', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '2', '2'),
  (300, TIMESTAMP'2026-12-01 13:00:00', '3', 'CHQ_NO_3', 3, 'PAY_DESC_3', 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '3', '3');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_PAY_DTL_history` (`SEQ_NO`, `header_change_oper`, `UPD_DATE`, `REPLICATIONDATETIME`) VALUES
  (1, 'D', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'D', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE` (`EDESC`, `SYS_CODE`, `SYS_TYPE`) VALUES
  ('EDESC_1', '1', 'PAY_METHOD'),
  ('EDESC_2', '2', 'PAY_TYPE'),
  ('EDESC_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_CLM_PAYMENT_SETTING` (`CLM_BANK_HOLDER_NAME`, `CLM_PAY_METHOD`, `VOU_NO`) VALUES
  ('CLM_BANK_HOLDER_NAME_1', 'CLM_PAY_METHOD_1', '1'),
  ('CLM_BANK_HOLDER_NAME_2', 'CLM_PAY_METHOD_2', '2'),
  ('CLM_BANK_HOLDER_NAME_3', 'CLM_PAY_METHOD_3', '3');

INSERT INTO `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_PAY_DTL` (`PAY_AMT`, `PAY_DATE`, `VOU_NO`, `CHQ_NO`, `SEQ_NO`, `PAY_DESC`, `BATCH_ID`, `SUBMIT_BY`, `REPLICATIONDATETIME`, `CRT_DATE`, `UPD_DATE`, `PAY_METHOD`, `PAY_TYPE`) VALUES
  (100, TIMESTAMP'2026-12-01 11:00:00', '1', 'CHQ_NO_1', 1, 'PAY_DESC_1', 1, 'P', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '1', '1'),
  (200, TIMESTAMP'2026-12-01 12:00:00', '2', 'CHQ_NO_2', 2, 'PAY_DESC_2', 2, 'M', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '2', '2'),
  (300, TIMESTAMP'2026-12-01 13:00:00', '3', 'CHQ_NO_3', 3, 'PAY_DESC_3', 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '3', '3');

INSERT INTO `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_PAY_DTL_history` (`SEQ_NO`, `header_change_oper`, `UPD_DATE`, `REPLICATIONDATETIME`) VALUES
  (1, 'D', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'D', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`SY_SYS_CODE` (`EDESC`, `SYS_CODE`, `SYS_TYPE`) VALUES
  ('EDESC_1', '1', 'PAY_METHOD'),
  ('EDESC_2', '2', 'PAY_TYPE'),
  ('EDESC_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('claims_payment', 'pid_1', 'root_pid_1', 'father_pid_1', 'claims_payment', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00'),
  ('claims_payment_maximus', 'pid_2', 'root_pid_2', 'father_pid_2', 'claims_payment', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00'),
  ('claims_payment_phoenix', 'pid_3', 'root_pid_3', 'father_pid_3', 'claims_payment', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
