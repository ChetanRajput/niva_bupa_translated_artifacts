-- Sample setup for update_policy_member_master_ohi_col_net_premium (jobs: update_policy_member_master_ohi_col_net_premium), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_member_premium` (`policy_no`, `member_no`, `source_application`, `last_updated_date_and_time`, `last_load_date`, `rn`, `status`, `job_name`, `net_premium`) VALUES
  ('1', '1', 'OHI', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 2, 'success', 'policy_member_premium_ohi', 100),
  ('2', '2', 'OHI', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 2, 'success', 'policy_member_premium_ohi', 200),
  ('3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3', 300);

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('update_policy_member_master_ohi_col_net_premium', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_member_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00'),
  ('policy_member_premium_ohi', 'pid_2', 'root_pid_2', 'father_pid_2', 'policy_member_master', 'success', TIMESTAMP'2026-12-10 14:24:44', TIMESTAMP'2026-12-10 14:24:44', TIMESTAMP'2026-12-10 14:24:44'),
  ('policy_premium_ohi', 'pid_3', 'root_pid_3', 'father_pid_3', 'policy_member_master', 'success', TIMESTAMP'2026-12-10 14:24:44', TIMESTAMP'2026-12-10 14:24:44', TIMESTAMP'2026-12-10 14:24:44');
