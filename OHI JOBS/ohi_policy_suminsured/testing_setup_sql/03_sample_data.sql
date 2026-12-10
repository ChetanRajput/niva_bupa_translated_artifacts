-- Sample setup for ohi_policy_suminsured (jobs: ohi_policy_suminsured), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (`AMOUNT`, `POEP_ID`, `PARA_ID`, `is_deleted`) VALUES
  (100, '1', 215689595, 'N'),
  (200, '2', 215689595, 'N'),
  (300, '3', 903, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `CODE`, `APPLICATION_ID`, `POLICY_NUMBER`, `VERSION`, `STATUS`, `is_deleted`) VALUES
  ('1', 100, 99999999999999, 100, 1, 'APPROVED', 'N'),
  ('2', 200, 99999999999999, 200, 1, 'APPROVED', 'N'),
  ('3', 300, 903, 300, 903, 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`ID`, `POLI_ID`, `LAST_UPDATED_DATE`, `is_deleted`) VALUES
  ('1', '1', TIMESTAMP'2026-12-01 11:00:00', 'N'),
  ('2', '2', TIMESTAMP'2026-12-01 12:00:00', 'N'),
  ('3', '3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`POEN_ID`, `is_deleted`, `ID`) VALUES
  ('1', 'N', '1'),
  ('2', 'N', '2'),
  ('3', 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('ohi_policy_suminsured', 'pid_1', 'root_pid_1', 'father_pid_1', 'ohi_policy_suminsured', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
