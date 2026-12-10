-- Sample setup for claims_value_added_services_maximus (jobs: claims_value_added_services_maximus), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_CLM_VAS` (`BOOKED_ID`, `BENEFIT_TYPE`, `CLAIM_TYPE`, `PREAUTH_ID`, `VOU_NO`, `BOOKED_AMT`, `PREAUTH_APP_AMT`, `CLAIM_APP_AMT`, `POLICY_NO`, `MBRSHP_NO`, `MEMBER_NAME`, `BOOKED_DATE`, `CONSULTATION_DATE`, `INV_DATE`, `APPROVER`, `DC_NAME`, `REPLICATIONDATETIME`, `CRT_DATE`, `UPD_DATE`, `STATUS`) VALUES
  ('BOOKED_ID_1', 'BENEFIT_TYPE_1', 'CLAIM_TYPE_1', 'PREAUTH_ID_1', '1', 100, 100, 100, 'POLICY_NO_1', 'MBRSHP_NO_1', 'MEMBER_NAME_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'APPROVER_1', 'DC_NAME_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('BOOKED_ID_2', 'BENEFIT_TYPE_2', 'CLAIM_TYPE_2', 'PREAUTH_ID_2', '2', 200, 200, 200, 'POLICY_NO_2', 'MBRSHP_NO_2', 'MEMBER_NAME_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'APPROVER_2', 'DC_NAME_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('BOOKED_ID_3', 'BENEFIT_TYPE_3', 'CLAIM_TYPE_3', 'PREAUTH_ID_3', '3', 300, 300, 300, 'POLICY_NO_3', 'MBRSHP_NO_3', 'MEMBER_NAME_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'APPROVER_3', 'DC_NAME_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`CL_PAY_DTL_VAS` (`PAY_DATE`, `SUBMIT_BY`, `PAY_AMT`, `CHQ_NO`, `PAY_METHOD`, `PAY_DESC`, `VOU_NO`, `PAY_TYPE`, `REPLICATIONDATETIME`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 'SUBMIT_BY_1', 100, 'CHQ_NO_1', 'PAY_METHOD_1', 'PAY_DESC_1', '1', '1', TIMESTAMP'2026-12-01 11:00:00'),
  (TIMESTAMP'2026-12-01 12:00:00', 'SUBMIT_BY_2', 200, 'CHQ_NO_2', 'PAY_METHOD_2', 'PAY_DESC_2', '2', '2', TIMESTAMP'2026-12-01 12:00:00'),
  (TIMESTAMP'2026-12-01 13:00:00', 'SUBMIT_BY_3', 300, 'CHQ_NO_3', 'PAY_METHOD_3', 'PAY_DESC_3', '3', '3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE` (`EDESC`, `SYS_CODE`, `SYS_TYPE`) VALUES
  ('EDESC_1', '1', 'VAS_STATUS'),
  ('EDESC_2', '2', 'PAY_TYPE'),
  ('EDESC_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('claims_value_added_services_maximus', 'pid_1', 'root_pid_1', 'father_pid_1', 'claims_value_added_services', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
