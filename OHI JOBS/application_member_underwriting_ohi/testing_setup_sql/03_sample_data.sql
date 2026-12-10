-- Sample setup for application_member_underwriting_ohi (jobs: application_member_underwriting_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`ID`, `etl_update_date`, `CODE`, `is_deleted`) VALUES
  ('1', TIMESTAMP'2026-12-01 11:00:00', 'CODE_1', 'N'),
  ('2', TIMESTAMP'2026-12-01 12:00:00', 'CODE_2', 'N'),
  ('3', TIMESTAMP'2026-12-01 13:00:00', 'CODE_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`APPLICATION_ID`, `VERSION`, `is_deleted`, `etl_update_date`, `ID`, `POLICY_NUMBER`, `CODE`, `IND_LAST_APPROVED_VERSION`, `UW_REMARK_MESSAGE`, `STATUS`) VALUES
  ('APPLICATION_ID_1', 1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1', 'POLICY_NUMBER_1', 'CODE_1', 'Y', 'UW_REMARK_MESSAGE_1', 'APPROVED'),
  ('APPLICATION_ID_2', 1, 'N', TIMESTAMP'2026-12-01 12:00:00', '2', 'POLICY_NUMBER_2', 'CODE_2', 'Y', 'UW_REMARK_MESSAGE_2', 'APPROVED'),
  ('APPLICATION_ID_3', 903, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'POLICY_NUMBER_3', 'CODE_3', 'zz_other_3', 'UW_REMARK_MESSAGE_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`POLI_ID`, `is_deleted`, `etl_update_date`, `ID`, `INSE_ID`, `UW_SYSTEM_REMARKS`, `UW_PRIVATE_REMARKS`, `UW_SYSTEM_DECISION`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `base_id`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', '1', 'UW_SYSTEM_REMARKS_1', 'UW_PRIVATE_REMARKS_1', 'UW_SYSTEM_DECISION_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', '2', 'UW_SYSTEM_REMARKS_2', 'UW_PRIVATE_REMARKS_2', 'UW_SYSTEM_DECISION_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3', 'UW_SYSTEM_REMARKS_3', 'UW_PRIVATE_REMARKS_3', 'UW_SYSTEM_DECISION_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_EXCLUSIONDETAILS_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `EXCLUSION_TYPE_DESCR`, `EXCLUSION_START_DATE`, `EXCLUSION_DESCR_DESCR`, `EXCLUSION_TYPE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'EXCLUSION_TYPE_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', 'EXCLUSION_DESCR_DESCR_1', 'PMNT_EXCL'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'EXCLUSION_TYPE_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', 'EXCLUSION_DESCR_DESCR_2', 'DAY1_PED'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'EXCLUSION_TYPE_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', 'EXCLUSION_DESCR_DESCR_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_UWDECISION_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `ID`, `UW_DECISION_TYPE`, `UW_INTERIM_DECISION`, `UW_FINAL_DECISION`, `UW_CLINICAL_REQ_DESCR`, `UW_CLINICAL_REQ`, `UW_OTHER_REQ`, `UW_COREASON`, `UW_PUBLIC_COMMENT`, `UW_DEC_REASON`, `UW_ACC_REASON`, `UW_NON_CLINICAL_REQ_DESCR`, `UW_DECISION_TIME_STAMP`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'ID_1', 'UW_DECISION_TYPE_1', 'UW_INTERIM_DECISION_1', 'UW_FINAL_DECISION_1', 'UW_CLINICAL_REQ_DESCR_1', 'UW_CLINICAL_REQ_1', 'UW_OTHER_REQ_1', 'UW_COREASON_1', 'UW_PUBLIC_COMMENT_1', 'UW_DEC_REASON_1', 'UW_ACC_REASON_1', 'UW_NON_CLINICAL_REQ_DESCR_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'ID_2', 'UW_DECISION_TYPE_2', 'UW_INTERIM_DECISION_2', 'UW_FINAL_DECISION_2', 'UW_CLINICAL_REQ_DESCR_2', 'UW_CLINICAL_REQ_2', 'UW_OTHER_REQ_2', 'UW_COREASON_2', 'UW_PUBLIC_COMMENT_2', 'UW_DEC_REASON_2', 'UW_ACC_REASON_2', 'UW_NON_CLINICAL_REQ_DESCR_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'ID_3', 'UW_DECISION_TYPE_3', 'UW_INTERIM_DECISION_3', 'UW_FINAL_DECISION_3', 'UW_CLINICAL_REQ_DESCR_3', 'UW_CLINICAL_REQ_3', 'UW_OTHER_REQ_3', 'UW_COREASON_3', 'UW_PUBLIC_COMMENT_3', 'UW_DEC_REASON_3', 'UW_ACC_REASON_3', 'UW_NON_CLINICAL_REQ_DESCR_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('application_member_underwriting_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'application_member_underwriting', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICY_ENROLLMENTS_DR_UWDECISION_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
