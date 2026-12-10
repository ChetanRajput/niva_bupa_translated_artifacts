-- Sample setup for policy_benefit_premium_ohi (jobs: policy_benefit_premium_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_staging_catalog`.`nivabupa_file_staging_staged`.`ohi_benefit_master` (`final_benefit_name`, `benefit_type`, `premium_component_code`, `active`) VALUES
  ('final_benefit_name_1', 'benefit_type_1', '1', 1),
  ('final_benefit_name_2', 'benefit_type_2', '2', 1),
  ('final_benefit_name_3', 'benefit_type_3', '3', 903);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_BASE_FINANCIAL_OBJECTS_BV` (`POLICY_GID`, `is_deleted`, `ID`, `etl_update_date`, `base_id`) VALUES
  ('1', 'N', '1', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  ('2', 'N', '2', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  ('3', 'zz_other_3', '3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_FINANCIAL_TRANSACTIONS_BV` (`ID`, `is_deleted`, `etl_update_date`, `BFOB_ID`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAILS_BV` (`FTRN_ID`, `is_deleted`, `etl_update_date`, `ID`, `AMOUNT`, `COMPONENT_CODE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', 100, '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', 200, '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', 300, '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_DETAIL_PROC_DATA_BV` (`FTDL_ID`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_TRANS_PROCESS_DATA_BV` (`FIN_MESSAGE_ID`, `FTRN_ID`, `is_deleted`, `etl_update_date`, `POLICY_NUMBER`, `FIN_MESSAGE_HANDLED_DATETIME`) VALUES
  (100, '1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', TIMESTAMP'2026-12-01 11:00:00'),
  (200, '2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', TIMESTAMP'2026-12-01 12:00:00'),
  (300, '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`GID`, `POLICY_NUMBER`, `is_deleted`, `STATUS`, `etl_update_date`, `VERSION`, `APPLICATION_ID`, `CREATION_DATE`, `LAST_UPDATED_DATE`) VALUES
  ('1', '1', 'N', 'APPROVED', TIMESTAMP'2026-12-01 11:00:00', 'VERSION_1', 1, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '2', 'N', 'APPROVED', TIMESTAMP'2026-12-01 12:00:00', 'VERSION_2', 2, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', '3', 'zz_other_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'VERSION_3', 3, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_benefit_premium_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_benefit_premium', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'FIN_BASE_FINANCIAL_OBJECTS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
