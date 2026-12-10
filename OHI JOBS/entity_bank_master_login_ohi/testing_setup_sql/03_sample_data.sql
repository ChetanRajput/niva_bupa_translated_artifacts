-- Sample setup for entity_bank_master_login_ohi (jobs: entity_bank_master_login_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (`APPLICATION_ID`, `CUSTOMER_ID`, `BANK_ACCOUNT_NUMBER`, `BANK_IDENTIFIER_CODE`, `BANK_NAME`, `CHQ_BRANCH`, `LAST_UPDATED_DATE`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'CUSTOMER_ID_1', 'BANK_ACCOUNT_NUMBER_1', 'BANK_IDENTIFIER_CODE_1', 'BANK_NAME_1', 'CHQ_BRANCH_1', TIMESTAMP'2026-12-01 11:00:00', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'CUSTOMER_ID_2', 'BANK_ACCOUNT_NUMBER_2', 'BANK_IDENTIFIER_CODE_2', 'BANK_NAME_2', 'CHQ_BRANCH_2', TIMESTAMP'2026-12-01 12:00:00', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'CUSTOMER_ID_3', 'BANK_ACCOUNT_NUMBER_3', 'BANK_IDENTIFIER_CODE_3', 'BANK_NAME_3', 'CHQ_BRANCH_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`RENEWAL_VERSION`, `APPLICATION_ID`, `is_deleted`, `VERSION`, `ID`, `CODE`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `IND_LAST_APPROVED_VERSION`, `etl_update_date`) VALUES
  ('1', '99999999999999', 'N', 1, 1, 'CODE_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'Y', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '99999999999999', 'N', 1, 2, 'CODE_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'Y', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', 'zz_other_3', 903, 3, 'CODE_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (`BASE_TABLE_ID`, `START_DATE`, `AGENT_CODE`, `AM_RM_CODE`, `AM_RM_NAME`, `TELESALES_CODE`, `TELESALES_NAME`, `END_DATE`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', 'AGENT_CODE_1', 'AM_RM_CODE_1', 'AM_RM_NAME_1', 'TELESALES_CODE_1', 'TELESALES_NAME_1', TIMESTAMP'2026-12-10 11:00:13', 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, TIMESTAMP'2026-12-01 12:00:00', 'AGENT_CODE_2', 'AM_RM_CODE_2', 'AM_RM_NAME_2', 'TELESALES_CODE_2', 'TELESALES_NAME_2', TIMESTAMP'2026-12-10 11:00:13', 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, TIMESTAMP'2026-12-01 13:00:00', 'AGENT_CODE_3', 'AM_RM_CODE_3', 'AM_RM_NAME_3', 'TELESALES_CODE_3', 'TELESALES_NAME_3', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV` (`BRANCH_ACCT_NO`, `LG_NAME`, `BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  ('BRANCH_ACCT_NO_1', 'LG_NAME_1', 1, 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  ('BRANCH_ACCT_NO_2', 'LG_NAME_2', 2, 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  ('BRANCH_ACCT_NO_3', 'LG_NAME_3', 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `RELA_ID_PERS`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  (1, '1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, '2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`CODE`, `ID`, `is_deleted`, `etl_update_date`) VALUES
  ('CODE_1', '1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('CODE_2', '2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('CODE_3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('entity_bank_master_login_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'entity_bank_master_login', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICYHOLDERS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
