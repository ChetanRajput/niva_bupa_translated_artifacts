-- Sample setup for nominee_master_ohi (jobs: nominee_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_AGENTS_BV` (`CODE`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (`POLICY_GID`, `is_deleted`, `etl_update_date`, `ID`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (`POEP_ID`, `PARA_ID`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 100, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 200, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 300, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`RENEWAL_VERSION`, `APPLICATION_ID`, `is_deleted`, `VERSION`, `ID`, `CODE`, `IND_LAST_APPROVED_VERSION`, `PREMIUM_AMOUNT`, `POLICY_SUB_STATUS`, `CREATION_DATE`, `POLICY_NUMBER`, `LAST_UPDATED_DATE`, `etl_update_date`, `GID`, `STATUS`) VALUES
  ('1', '99999999999999', 'N', 1, 1, '1', 'Y', 'PREMIUM_AMOUNT_1', 'POLICY_SUB_STATUS_1', TIMESTAMP'2026-12-01 11:00:00', 'POLICY_NUMBER_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '1', 'APPROVED'),
  ('2', '99999999999999', 'N', 1, 2, '2', 'Y', 'PREMIUM_AMOUNT_2', 'POLICY_SUB_STATUS_2', TIMESTAMP'2026-12-01 12:00:00', 'POLICY_NUMBER_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '2', 'APPROVED'),
  ('3', 'zz_other_3', 'zz_other_3', 903, 3, '3', 'zz_other_3', 'PREMIUM_AMOUNT_3', 'POLICY_SUB_STATUS_3', TIMESTAMP'2026-12-01 13:00:00', 'POLICY_NUMBER_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `AGENT_CODE`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV` (`BASE_TABLE_ID`, `START_DATE`, `AGENT_CODE`, `LG_CODE`, `LG_NAME`, `SP_CODE`, `SP_NAME`, `BRANCH_NAME`, `BRANCH_CODE`, `BANK_CUSTOMER_ID`, `END_DATE`, `is_deleted`, `etl_update_date`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', '1', 'LG_CODE_1', 'LG_NAME_1', 'SP_CODE_1', 'SP_NAME_1', 'BRANCH_NAME_1', 'BRANCH_CODE_1', 'BANK_CUSTOMER_ID_1', TIMESTAMP'2026-12-10 14:22:11', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, TIMESTAMP'2026-12-01 12:00:00', '2', 'LG_CODE_2', 'LG_NAME_2', 'SP_CODE_2', 'SP_NAME_2', 'BRANCH_NAME_2', 'BRANCH_CODE_2', 'BANK_CUSTOMER_ID_2', TIMESTAMP'2026-12-10 14:22:11', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, TIMESTAMP'2026-12-01 13:00:00', '3', 'LG_CODE_3', 'LG_NAME_3', 'SP_CODE_3', 'SP_NAME_3', 'BRANCH_NAME_3', 'BRANCH_CODE_3', 'BANK_CUSTOMER_ID_3', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_NOMINEEDETAILS_BV` (`NOMINEE_NAME`, `NOMINEE_RELATIONSHIP`, `NOMINEE_DATE_OF_BIRTH`, `BASE_TABLE_ID`) VALUES
  ('NOMINEE_NAME_1', 'NOMINEE_RELATIONSHIP_1', TIMESTAMP'2026-12-01 11:00:00', 1),
  ('NOMINEE_NAME_2', 'NOMINEE_RELATIONSHIP_2', TIMESTAMP'2026-12-01 12:00:00', 2),
  ('NOMINEE_NAME_3', 'NOMINEE_RELATIONSHIP_3', TIMESTAMP'2026-12-01 13:00:00', 3);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `RELA_ID_PERS`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `ID`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV` (`BASE_TABLE_ID`, `is_deleted`) VALUES
  ('BASE_TABLE_ID_1', 'N'),
  ('BASE_TABLE_ID_2', 'N'),
  ('BASE_TABLE_ID_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`POEN_ID`, `is_deleted`, `etl_update_date`, `ID`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`ID`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('nominee_master_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'nominee_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_DR_AGENTDETAILS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
