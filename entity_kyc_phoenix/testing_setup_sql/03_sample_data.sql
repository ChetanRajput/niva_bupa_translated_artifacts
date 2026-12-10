-- Sample setup for entity_kyc_phoenix (jobs: entity_kyc_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`MR_CUSTOMER_TBL` (`PIVOTAL_ID`, `CONT_NO`, `PROP_NOT_INS`, `GSTIN_NO`, `KYC_DONE`, `PAN_NO`, `AADHAR_NO`, `CRT_DATE`, `UPD_DATE`, `REPLICATIONDATETIME`) VALUES
  ('PIVOTAL_ID_1', 1, 'N', 'GSTIN_NO_1', 'KYC_DONE_1', 'PAN_NO_1', 'AADHAR_NO_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('PIVOTAL_ID_2', 2, 'N', 'GSTIN_NO_2', 'KYC_DONE_2', 'PAN_NO_2', 'AADHAR_NO_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('PIVOTAL_ID_3', 3, 'zz_other_3', 'GSTIN_NO_3', 'KYC_DONE_3', 'PAN_NO_3', 'AADHAR_NO_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('entity_kyc_phoenix', 'pid_1', 'root_pid_1', 'father_pid_1', 'entity_kyc', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
