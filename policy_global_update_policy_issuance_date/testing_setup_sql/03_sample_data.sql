-- Sample setup for policy_global_update_policy_issuance_date (jobs: policy_global_update_policy_issuance_date), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_member_premium` (`transaction_date`, `cont_no`, `cont_yymm`, `policy_nol`, `policy_gwp`, `gross_premium`, `business_model`, `transaction_status`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 'cont_no_1', 'cont_yymm_1', 100, 100, 100, 'B2O', 'F'),
  (TIMESTAMP'2026-12-01 12:00:00', 'cont_no_2', 'cont_yymm_2', 200, 200, 200, 'B2B', 'F'),
  (TIMESTAMP'2026-12-01 13:00:00', 'cont_no_3', 'cont_yymm_3', 300, 300, 300, 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `table_name`, `status`, `created_date`, `modified_date`, `root_pid`, `pid`, `father_pid`, `last_load_date`) VALUES
  ('policy_global_update_policy_issuance_date', 'policy_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', 'root_pid_1', 'pid_1', 'father_pid_1', TIMESTAMP'2020-01-01 00:00:00');
