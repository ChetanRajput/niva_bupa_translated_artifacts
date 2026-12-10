-- Sample setup for application_workflow_ohi (jobs: application_workflow_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_staging_catalog`.`nivabupa_file_staging_staged`.`parameter` (`name`, `parameter`, `key`, `lookup`) VALUES
  ('name_1', '1', 'Retail Operations', 'Function'),
  ('name_2', '2', 'Retail Operations', 'Sub-Category'),
  ('name_3', '3', 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (`POLICY_GID`, `is_deleted`, `etl_update_date`, `ID`, `CREATION_DATE`, `LAST_UPDATED_DATE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `TIMESTAMP`, `CURRENT_QC_BUCKET`, `PREVIOUS_QC_BUCKET`, `ASSIGNED_BY`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '1', 'PREVIOUS_QC_BUCKET_1', 'ASSIGNED_BY_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '2', 'PREVIOUS_QC_BUCKET_2', 'ASSIGNED_BY_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '3', 'PREVIOUS_QC_BUCKET_3', 'ASSIGNED_BY_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`APPLICATION_ID`, `is_deleted`, `etl_update_date`, `ID`, `GID`, `POLICY_NUMBER`, `CODE`, `IND_LAST_APPROVED_VERSION`, `VERSION`, `STATUS`, `RENEWAL_VERSION`) VALUES
  (100, 'N', TIMESTAMP'2026-12-01 11:00:00', 1, '1', 'POLICY_NUMBER_1', 'CODE_1', 'Y', 1, 'APPROVED', '1'),
  (200, 'N', TIMESTAMP'2026-12-01 12:00:00', 2, '2', 'POLICY_NUMBER_2', 'CODE_2', 'Y', 1, 'APPROVED', '2'),
  (300, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 3, '3', 'POLICY_NUMBER_3', 'CODE_3', 'zz_other_3', 903, 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `RELA_ID_PERS`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `LOADING_AMOUNT`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', 100),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', 200),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 300);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`ID`, `is_deleted`, `etl_update_date`, `CODE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'CODE_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'CODE_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'CODE_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('application_workflow_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'application_workflow', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICY_ENROLLMENTS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
