-- Sample setup for pendency_reason_master_ohi (jobs: pendency_reason_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (`POLICY_GID`, `is_deleted`, `etl_update_date`, `ID`, `CURRENT_QC_BUCKET_DESCR`, `RAISE_DATE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', 'CURRENT_QC_BUCKET_DESCR_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', 'CURRENT_QC_BUCKET_DESCR_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'CURRENT_QC_BUCKET_DESCR_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `RAISE_REMARKS`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'RAISE_REMARKS_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'RAISE_REMARKS_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'RAISE_REMARKS_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`APPLICATION_ID`, `is_deleted`, `etl_update_date`, `GID`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `VERSION`, `RENEWAL_VERSION`) VALUES
  (99999999999999, 'N', TIMESTAMP'2026-12-01 11:00:00', '1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 1, '1'),
  (99999999999999, 'N', TIMESTAMP'2026-12-01 12:00:00', '2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 1, '2'),
  (903, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 903, '3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('pendency_reason_master_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'pendency_reason_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
