-- Sample setup for member_benefit_limit_ohi (jobs: member_benefit_limit_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_staging_catalog`.`nivabupa_file_staging_staged`.`ohi_benefit_master` (`final_benefit_name`, `benefit_type`, `limit_code`, `active`) VALUES
  ('final_benefit_name_1', 'benefit_type_1', '1', 1),
  ('final_benefit_name_2', 'benefit_type_2', '2', 1),
  ('final_benefit_name_3', 'benefit_type_3', '3', 903);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`ID`, `is_deleted`, `etl_update_date`, `CODE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'CODE_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'CODE_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'CODE_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_ALIASES_BV` (`ID`, `is_deleted`, `etl_update_date`, `TYPE`, `CODE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'A', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'N', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (`POEP_ID`, `is_deleted`, `etl_update_date`, `PARA_ID`, `AMOUNT`, `NUMBER_OF_UNITS`, `PERCENTAGE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', 'AMOUNT_1', 'NUMBER_OF_UNITS_1', 'PERCENTAGE_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', 'AMOUNT_2', 'NUMBER_OF_UNITS_2', 'PERCENTAGE_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'AMOUNT_3', 'NUMBER_OF_UNITS_3', 'PERCENTAGE_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`POLICY_NUMBER`, `is_deleted`, `IND_LAST_APPROVED_VERSION`, `etl_update_date`, `ID`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `VERSION`, `STATUS`) VALUES
  (100, 'N', 'Y', TIMESTAMP'2026-12-01 11:00:00', '1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'VERSION_1', 'APPROVED'),
  (200, 'N', 'Y', TIMESTAMP'2026-12-01 12:00:00', '2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'VERSION_2', 'APPROVED'),
  (300, 'zz_other_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'VERSION_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `INSE_ID`, `ID`, `policy_number`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', '1', 100),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', '2', 200),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3', 300);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`POEN_ID`, `is_deleted`, `etl_update_date`, `ID`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('member_benefit_limit_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'member_benefit_limit', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICY_ENROLLMENTS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
