-- Sample setup for claims_deduction_reason_master_phoenix (jobs: claims_deduction_reason_master_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`.`CL_REJ_CODE` (`REJ_CODE`, `OVR_ALLOW`, `PROV_STATUS`, `MBR_STATUS`, `PARTIAL_REJ`, `REJ_TYPE`, `PROV_REJ_DESC`, `MBR_REJ_DESC`, `REPLICATIONDATETIME`, `CRT_DATE`, `UPD_DATE`) VALUES
  ('REJ_CODE_1', 'OVR_ALLOW_1', 'PROV_STATUS_1', 'MBR_STATUS_1', 'PARTIAL_REJ_1', 'REJ_TYPE_1', 'PROV_REJ_DESC_1', 'MBR_REJ_DESC_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('REJ_CODE_2', 'OVR_ALLOW_2', 'PROV_STATUS_2', 'MBR_STATUS_2', 'PARTIAL_REJ_2', 'REJ_TYPE_2', 'PROV_REJ_DESC_2', 'MBR_REJ_DESC_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('REJ_CODE_3', 'OVR_ALLOW_3', 'PROV_STATUS_3', 'MBR_STATUS_3', 'PARTIAL_REJ_3', 'REJ_TYPE_3', 'PROV_REJ_DESC_3', 'MBR_REJ_DESC_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `table_name`, `status`, `created_date`, `modified_date`, `root_pid`, `pid`, `father_pid`, `last_load_date`) VALUES
  ('claims_deduction_reason_master_phoenix', 'claims_deduction_reason_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', 'root_pid_1', 'pid_1', 'father_pid_1', TIMESTAMP'2020-01-01 00:00:00');
