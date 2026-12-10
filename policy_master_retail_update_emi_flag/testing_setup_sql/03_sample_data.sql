-- Sample setup for policy_master_retail_update_emi_flag (jobs: policy_master_retail_update_emi_flag), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CONT_EMI_PAYSHD` (`UPD_DATE`, `CONT_NO`, `CONT_YYMM`, `REPLICATIONDATETIME`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 'CONT_NO_1', 'CONT_YYMM_1', TIMESTAMP'2026-12-01 11:00:00'),
  (TIMESTAMP'2026-12-01 12:00:00', 'CONT_NO_2', 'CONT_YYMM_2', TIMESTAMP'2026-12-01 12:00:00'),
  (TIMESTAMP'2026-12-01 13:00:00', 'CONT_NO_3', 'CONT_YYMM_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_master_retail_update_emi_flag', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
