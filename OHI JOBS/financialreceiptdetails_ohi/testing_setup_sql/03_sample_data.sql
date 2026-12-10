-- Sample setup for financialreceiptdetails_ohi (jobs: financialreceiptdetails_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_libra_catalog`.`nivabupa_libra_raw`.`CASE_WEBSITE_TRANSACTION` (`NETAMOUNT`, `SETTLEMENTDATE`, `PGIREFNO`, `TRANSACTIONMODE`, `APPLNO`, `SEQNO`, `REPLICATIONDATETIME`, `UPD_DATE`) VALUES
  ('1', TIMESTAMP'2026-12-01 11:00:00', 'PGIREFNO_1', 'TRANSACTIONMODE_1', '1', 'SEQNO_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', TIMESTAMP'2026-12-01 12:00:00', 'PGIREFNO_2', 'TRANSACTIONMODE_2', '2', 'SEQNO_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', TIMESTAMP'2026-12-01 13:00:00', 'PGIREFNO_3', 'TRANSACTIONMODE_3', '3', 'SEQNO_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (`CODE`, `RECEIPT_NUMBER`, `APPLICATION_ID`, `AMOUNT`, `TRANSACTION_DATE`, `PAPER_REMITTANCE_CODE`, `MODE_OF_PAYMENT`, `POLICY_NUMBER`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `RTF_DATE_TIME`, `is_deleted`, `etl_update_date`, `CODE_TYPE`) VALUES
  ('CODE_1', 'RECEIPT_NUMBER_1', '1', '1', TIMESTAMP'2026-12-01 11:00:00', '', '', 'POLICY_NUMBER_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '01-12-26 11:00:00', 'N', TIMESTAMP'2026-12-01 11:00:00', 'BILL'),
  ('CODE_2', 'RECEIPT_NUMBER_2', '2', '2', TIMESTAMP'2026-12-01 12:00:00', '', '', 'POLICY_NUMBER_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '01-12-26 12:00:00', 'N', TIMESTAMP'2026-12-01 12:00:00', 'BILL'),
  ('CODE_3', 'RECEIPT_NUMBER_3', '3', '3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', 'zz_other_3', 'POLICY_NUMBER_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '01-12-26 13:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `APPLICATION_ID`, `CODE`, `IND_LAST_APPROVED_VERSION`, `VERSION`, `is_deleted`, `etl_update_date`, `RENEWAL_VERSION`, `base_id`) VALUES
  ('1', 'APPLICATION_ID_1', 'CODE_1', 'Y', 1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1', 'base_id_1'),
  ('2', 'APPLICATION_ID_2', 'CODE_2', 'Y', 1, 'N', TIMESTAMP'2026-12-01 12:00:00', '2', 'base_id_2'),
  ('3', 'APPLICATION_ID_3', 'CODE_3', 'zz_other_3', 903, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `RELA_ID_PERS`, `is_deleted`, `etl_update_date`) VALUES
  ('1', '1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`CODE`, `FIRST_NAME`, `NAME`, `ID`, `is_deleted`, `etl_update_date`) VALUES
  ('CODE_1', 'FIRST_NAME_1', 'NAME_1', '1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('CODE_2', 'FIRST_NAME_2', 'NAME_2', '2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('CODE_3', 'FIRST_NAME_3', 'NAME_3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('financialreceiptdetails_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'financialreceiptdetails', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'FIN_REGISTRATIONS_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
