-- Sample setup for policy_product_ohi (jobs: policy_product_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`CODE`, `is_deleted`, `ID`) VALUES
  ('1', 'N', 100),
  ('2', 'N', 200),
  ('3', 'zz_other_3', 300);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`PAS_PRODUCTS_BV` (`DESCR`, `ID`, `is_deleted`, `etl_update_date`) VALUES
  ('DESCR_1', 1, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('DESCR_2', 2, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('DESCR_3', 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_AGENTS_BV` (`CODE`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (`POLICY_GID`, `is_deleted`, `etl_update_date`, `ID`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 1),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 2),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 3);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (`CODE`, `DESCR`, `PRODUCT_ID`, `ID`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'DESCR_1', 'PRODUCT_ID_1', 1, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'DESCR_2', 'PRODUCT_ID_2', 2, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'DESCR_3', 'PRODUCT_ID_3', 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLL_PRODUCT_DETAILS_BV` (`ENPR_ID`, `is_deleted`, `PROD_ID`) VALUES
  (1, 'N', 1),
  (2, 'N', 2),
  (3, 'zz_other_3', 3);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_ALIASES_BV` (`ID`, `CODE`, `is_deleted`) VALUES
  (1, 'BASE_SUM_INSURED', 'N'),
  (2, 'PERSONAL_ACCIDENT_SI', 'N'),
  (3, '903', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (`POEP_ID`, `PARA_ID`, `AMOUNT`, `is_deleted`, `START_DATE`, `etl_update_date`) VALUES
  (1, 1, '1', 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 2, '2', 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 3, '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `VERSION`, `POLICY_NUMBER`, `ADULTS_COVERED`, `CHILD_COVERED`, `PLAN_NAME`, `ROOM_RENT_MODIFICATION`, `IS_ACH_SIOPTED_DESCR`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `RENEWAL_VERSION`, `APPLICATION_ID`, `is_deleted`, `STATUS`, `OLDEST_MEMBER_ON_POLICY`, `CODE`, `etl_update_date`, `GID`, `base_id`) VALUES
  (1, 'VERSION_1', 'POLICY_NUMBER_1', 100, 100, 'PLAN_NAME_1', 'ROOM_RENT_MODIFICATION_1', 'IS_ACH_SIOPTED_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '1', '1', 'N', 'APPROVED', '1', '1', TIMESTAMP'2026-12-01 11:00:00', '1', 'base_id_1'),
  (2, 'VERSION_2', 'POLICY_NUMBER_2', 200, 200, 'PLAN_NAME_2', 'ROOM_RENT_MODIFICATION_2', 'IS_ACH_SIOPTED_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '2', '2', 'N', 'APPROVED', '2', '2', TIMESTAMP'2026-12-01 12:00:00', '2', 'base_id_2'),
  (3, 'VERSION_3', 'POLICY_NUMBER_3', 300, 300, 'PLAN_NAME_3', 'ROOM_RENT_MODIFICATION_3', 'IS_ACH_SIOPTED_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '3', '3', 'zz_other_3', 'zz_other_3', '3', '3', TIMESTAMP'2026-12-01 13:00:00', '3', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (`BASE_TABLE_ID`, `COVERAGE_TYPE`, `COVERAGE_TYPE_DESCR`, `is_deleted`, `START_DATE`, `etl_update_date`) VALUES
  (1, 'COVERAGE_TYPE_1', 'COVERAGE_TYPE_DESCR_1', 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'COVERAGE_TYPE_2', 'COVERAGE_TYPE_DESCR_2', 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'COVERAGE_TYPE_3', 'COVERAGE_TYPE_DESCR_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (`SALES_BRANCH`, `BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `AGENT_CODE`) VALUES
  ('SALES_BRANCH_1', 1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('SALES_BRANCH_2', 2, 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('SALES_BRANCH_3', 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `AGENT_CODE`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_GL_BV` (`BASE_TABLE_ID`, `PRODUCT`, `LOB`, `is_deleted`, `START_DATE`) VALUES
  (1, 'PRODUCT_1', 'LOB_1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'PRODUCT_2', 'LOB_2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'PRODUCT_3', 'LOB_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `RELA_ID_PERS`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', 1),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', 2),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 3);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`PED_TENURE`, `POLI_ID`, `is_deleted`, `ID`, `INSE_ID`, `etl_update_date`, `base_id`) VALUES
  ('1', 1, 'N', 1, 100, TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  ('2', 2, 'N', 2, 200, TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  ('3', 3, 'zz_other_3', 3, 300, TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV` (`WAITING_PERIOD_APPLICABLE`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  ('WAITING_PERIOD_APPLICABLE_1', 1, 'N'),
  ('WAITING_PERIOD_APPLICABLE_2', 2, 'N'),
  ('WAITING_PERIOD_APPLICABLE_3', 3, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`ID`, `POEN_ID`, `ENPR_ID`, `is_deleted`, `START_DATE`, `etl_update_date`) VALUES
  (1, 1, 1, 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 2, 2, 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 3, 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`ID`, `is_deleted`, `etl_update_date`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_product_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_product', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICY_ENROLLMENTS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
