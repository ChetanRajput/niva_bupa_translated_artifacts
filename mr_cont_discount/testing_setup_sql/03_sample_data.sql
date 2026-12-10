-- Sample setup for mr_cont_discount (jobs: mr_cont_discount), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CONT_DISCOUNT` (`RECORD_ID`, `CONT_NO`, `CONT_YYMM`, `RENEW_YEAR_NO`, `DISCOUNT_LEVEL`, `DISCOUNT`, `LEVEL_LOCK`, `DISCOUNT_TYPE`, `RECOVERY_PERCENTAGE`, `CRT_DATE`, `UPD_DATE`, `EFF_DATE`, `END_DATE`, `VINTAGE_LOADING_TYPE`, `VINTAGE_LOADING_VALUE`, `COHORT_EXP`, `REPLICATIONDATETIME`) VALUES
  (100, 'CONT_NO_1', 'CONT_YYMM_1', 'RENEW_YEAR_NO_1', 100, 100, 100, 'DISCOUNT_TYPE_1', 100, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'VINTAGE_LOADING_TYPE_1', 100, 100, TIMESTAMP'2026-12-01 11:00:00'),
  (200, 'CONT_NO_2', 'CONT_YYMM_2', 'RENEW_YEAR_NO_2', 200, 200, 200, 'DISCOUNT_TYPE_2', 200, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'VINTAGE_LOADING_TYPE_2', 200, 200, TIMESTAMP'2026-12-01 12:00:00'),
  (300, 'CONT_NO_3', 'CONT_YYMM_3', 'RENEW_YEAR_NO_3', 300, 300, 300, 'DISCOUNT_TYPE_3', 300, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'VINTAGE_LOADING_TYPE_3', 300, 300, TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `table_name`, `status`, `created_date`, `modified_date`, `root_pid`, `pid`, `father_pid`, `last_load_date`) VALUES
  ('mr_cont_discount', 'mr_cont_discount', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', 'root_pid_1', 'pid_1', 'father_pid_1', TIMESTAMP'2020-01-01 00:00:00');
