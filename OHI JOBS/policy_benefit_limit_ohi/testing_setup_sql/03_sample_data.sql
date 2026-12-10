-- Sample setup for policy_benefit_limit_ohi (jobs: policy_benefit_limit_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_staging_catalog`.`nivabupa_file_staging_staged`.`ohi_benefit_master` (`final_benefit_name`, `limit_code`, `active`, `opted_code`) VALUES
  ('final_benefit_name_1', '1', 1, '1'),
  ('final_benefit_name_2', '2', 1, '2'),
  ('final_benefit_name_3', '3', 903, '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`PAS_PRODUCTS_BV` (`ID`, `is_deleted`, `etl_update_date`, `DESCR`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'DESCR_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'DESCR_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'DESCR_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ADD_ONS_BV` (`ID`, `is_deleted`, `etl_update_date`, `CODE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLL_PRODUCT_DETAILS_BV` (`ENPR_ID`, `is_deleted`, `etl_update_date`, `PROD_ID`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_ALIASES_BV` (`ID`, `is_deleted`, `etl_update_date`, `TYPE`, `CODE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'A', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'N', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (`POEP_ID`, `is_deleted`, `etl_update_date`, `PARA_ID`, `AMOUNT`, `NUMBER_OF_UNITS`, `PERCENTAGE`, `START_DATE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', 'AMOUNT_1', 'NUMBER_OF_UNITS_1', 'PERCENTAGE_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', 'AMOUNT_2', 'NUMBER_OF_UNITS_2', 'PERCENTAGE_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'AMOUNT_3', 'NUMBER_OF_UNITS_3', 'PERCENTAGE_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`POLICY_NUMBER`, `is_deleted`, `STATUS`, `etl_update_date`, `ID`, `APPLICATION_ID`, `CREATION_DATE`, `LAST_UPDATED_DATE`) VALUES
  (1, 'N', 'APPROVED', TIMESTAMP'2026-12-01 11:00:00', '1', 'APPLICATION_ID_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'N', 'APPROVED', TIMESTAMP'2026-12-01 12:00:00', '2', 'APPLICATION_ID_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'APPLICATION_ID_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ADD_ONS_BV` (`POEP_ID`, `is_deleted`, `etl_update_date`, `ADDO_ID`, `START_DATE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `ID`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`POEN_ID`, `is_deleted`, `etl_update_date`, `ENPR_ID`, `ID`, `START_DATE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', '1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', '2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_benefit_limit_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_benefit_limit', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICY_ENROLLMENTS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
