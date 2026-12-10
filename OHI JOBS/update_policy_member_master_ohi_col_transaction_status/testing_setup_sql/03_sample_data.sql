-- Sample setup for update_policy_member_master_ohi_col_transaction_status (jobs: update_policy_member_master_ohi_col_transaction_status), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_member_premium` (`member_no`, `policy_no`, `transaction_status`, `source_application`, `last_upd_date`, `last_load_date`, `rn`, `status`, `job_name`) VALUES
  ('member_no_1', 'policy_no_1', 'transaction_status_1', 'OHI', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 2, 'success', 'policy_member_premium_ohi'),
  ('member_no_2', 'policy_no_2', 'transaction_status_2', 'OHI', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 2, 'success', 'policy_member_premium_ohi'),
  ('member_no_3', 'policy_no_3', 'transaction_status_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('update_policy_member_master_ohi_col_transaction_status', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_member_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00'),
  ('policy_premium_ohi', 'pid_2', 'root_pid_2', 'father_pid_2', 'policy_member_master', 'success', TIMESTAMP'2026-12-10 14:24:46', TIMESTAMP'2026-12-10 14:24:46', TIMESTAMP'2026-12-10 14:24:46'),
  ('policy_member_premium_ohi', 'pid_3', 'root_pid_3', 'father_pid_3', 'policy_member_master', 'success', TIMESTAMP'2026-12-10 14:24:46', TIMESTAMP'2026-12-10 14:24:46', TIMESTAMP'2026-12-10 14:24:46');
