-- Sample setup for entity_kyc_ohi (jobs: entity_kyc_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`ID`, `is_deleted`, `etl_update_date`, `CODE`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', 'CODE_1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', 'CODE_2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'CODE_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `is_deleted`, `etl_update_date`, `CODE`, `IND_LAST_APPROVED_VERSION`, `APPLICATION_ID`, `VERSION`, `STATUS`, `base_id`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', 100, 'Y', 99999999999999, 'VERSION_1', 'APPROVED', 'base_id_1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', 200, 'Y', 81101598135, 'VERSION_2', 'APPROVED', 'base_id_2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 300, 'zz_other_3', 903, 'VERSION_3', 'zz_other_3', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `RELA_ID_PERS`, `CREATION_DATE`, `LAST_UPDATED_DATE`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', 1, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', 2, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 3, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `INSE_ID`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', 1),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', 2),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 3);

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`ID`, `is_deleted`, `etl_update_date`, `CODE`, `GSTIN_NO`, `PAN_NUMBER`, `AADHAR_NUMBER`, `PASSPORT_NUMBER`, `ABHA_ID`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', 'CODE_1', 'GSTIN_NO_1', 'PAN_NUMBER_1', 'AADHAR_NUMBER_1', 'PASSPORT_NUMBER_1', 'ABHA_ID_1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', 'CODE_2', 'GSTIN_NO_2', 'PAN_NUMBER_2', 'AADHAR_NUMBER_2', 'PASSPORT_NUMBER_2', 'ABHA_ID_2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'CODE_3', 'GSTIN_NO_3', 'PAN_NUMBER_3', 'AADHAR_NUMBER_3', 'PASSPORT_NUMBER_3', 'ABHA_ID_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_DR_KYCINFORMATION_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `CKYC_NUMBER`, `KYC_IDENTITY_RECORD_NUMBER`, `KYC_ADDRESS_RECORD_NUMBER`, `CKYC_CONSENT`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', 'CKYC_NUMBER_1', 'KYC_IDENTITY_RECORD_NUMBER_1', 'KYC_ADDRESS_RECORD_NUMBER_1', 'CKYC_CONSENT_1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', 'CKYC_NUMBER_2', 'KYC_IDENTITY_RECORD_NUMBER_2', 'KYC_ADDRESS_RECORD_NUMBER_2', 'CKYC_CONSENT_2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'CKYC_NUMBER_3', 'KYC_IDENTITY_RECORD_NUMBER_3', 'KYC_ADDRESS_RECORD_NUMBER_3', 'CKYC_CONSENT_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('entity_kyc_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'entity_kyc', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICYHOLDERS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
