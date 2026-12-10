-- Sample setup for policy_master_update_previous_renewed_policy_no (jobs: policy_master_update_previous_renewed_policy_no), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_member_master` (`policy_number`, `prev_membership_id`, `source_application`, `member_status`, `membership_id`, `upd_date_src`) VALUES
  ('policy_number_1', 'prev_membership_id_1', 'MAXIMUS', 'A', 'membership_id_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('policy_number_2', 'prev_membership_id_2', 'MAXIMUS', 'E', 'membership_id_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('policy_number_3', 'prev_membership_id_3', 'zz_other_3', 'zz_other_3', 'membership_id_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_master_update_previous_renewed_policy_no', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
