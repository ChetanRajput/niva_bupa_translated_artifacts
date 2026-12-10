-- Sample setup for policy_master_update_email_start_date (jobs: policy_master_update_email_start_date), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`DIGI_SIGN_SEND_MAIL` (`CUST_POLICY_NO`, `EMAIL_START_DATE`) VALUES
  ('CUST_POLICY_NO_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('CUST_POLICY_NO_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('CUST_POLICY_NO_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `table_name`, `status`, `created_date`, `modified_date`, `root_pid`, `pid`, `father_pid`, `last_load_date`) VALUES
  ('policy_master_update_email_start_date', 'policy_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', 'root_pid_1', 'pid_1', 'father_pid_1', TIMESTAMP'2020-01-01 00:00:00');
