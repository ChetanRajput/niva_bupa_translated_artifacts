-- Sample setup for internal_external_branchemployee_ohi (jobs: internal_external_branchemployee_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `CODE`, `APPLICATION_ID`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `POLICY_NUMBER`, `CHANNEL_DESCR`, `BRANCH_DESCR`, `is_deleted`, `VERSION`, `base_id`, `etl_update_date`, `RENEWAL_VERSION`) VALUES
  (1, 100, '99999999999999', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'POLICY_NUMBER_1', 'CHANNEL_DESCR_1', 'BRANCH_DESCR_1', 'N', 1, 'base_id_1', TIMESTAMP'2026-12-01 11:00:00', '1'),
  (2, 200, '99999999999999', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'POLICY_NUMBER_2', 'CHANNEL_DESCR_2', 'BRANCH_DESCR_2', 'N', 1, 'base_id_2', TIMESTAMP'2026-12-01 12:00:00', '2'),
  (3, 300, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'POLICY_NUMBER_3', 'CHANNEL_DESCR_3', 'BRANCH_DESCR_3', 'zz_other_3', 903, 'base_id_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (`BASE_TABLE_ID`, `START_DATE`, `AGENT_CODE`, `AM_RM_CODE`, `AM_RM_NAME`, `TELESALES_CODE`, `TELESALES_NAME`, `BM_CODE`, `AM_RM_MOBILE_NUMBER`, `AM_RM_EMAIL`, `END_DATE`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', 'AGENT_CODE_1', 'AM_RM_CODE_1', 'AM_RM_NAME_1', 'TELESALES_CODE_1', 'TELESALES_NAME_1', 'BM_CODE_1', 'AM_RM_MOBILE_NUMBER_1', 'AM_RM_EMAIL_1', TIMESTAMP'2026-12-10 11:00:55', 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, TIMESTAMP'2026-12-01 12:00:00', 'AGENT_CODE_2', 'AM_RM_CODE_2', 'AM_RM_NAME_2', 'TELESALES_CODE_2', 'TELESALES_NAME_2', 'BM_CODE_2', 'AM_RM_MOBILE_NUMBER_2', 'AM_RM_EMAIL_2', TIMESTAMP'2026-12-10 11:00:55', 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, TIMESTAMP'2026-12-01 13:00:00', 'AGENT_CODE_3', 'AM_RM_CODE_3', 'AM_RM_NAME_3', 'TELESALES_CODE_3', 'TELESALES_NAME_3', 'BM_CODE_3', 'AM_RM_MOBILE_NUMBER_3', 'AM_RM_EMAIL_3', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV` (`BASE_TABLE_ID`, `START_DATE`, `AGENT_CODE`, `LG_CODE`, `LG_NAME`, `SP_CODE`, `SP_NAME`, `BRANCH_NAME`, `BRANCH_CODE`, `BANK_CUSTOMER_ID`, `AM_RM_CODE`, `END_DATE`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', 'AGENT_CODE_1', 'LG_CODE_1', 'LG_NAME_1', 'SP_CODE_1', 'SP_NAME_1', 'BRANCH_NAME_1', 'BRANCH_CODE_1', 'BANK_CUSTOMER_ID_1', 'AM_RM_CODE_1', TIMESTAMP'2026-12-10 11:00:55', 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, TIMESTAMP'2026-12-01 12:00:00', 'AGENT_CODE_2', 'LG_CODE_2', 'LG_NAME_2', 'SP_CODE_2', 'SP_NAME_2', 'BRANCH_NAME_2', 'BRANCH_CODE_2', 'BANK_CUSTOMER_ID_2', 'AM_RM_CODE_2', TIMESTAMP'2026-12-10 11:00:55', 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, TIMESTAMP'2026-12-01 13:00:00', 'AGENT_CODE_3', 'LG_CODE_3', 'LG_NAME_3', 'SP_CODE_3', 'SP_NAME_3', 'BRANCH_NAME_3', 'BRANCH_CODE_3', 'BANK_CUSTOMER_ID_3', 'AM_RM_CODE_3', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_OTHERAGENTDETAILS_BV` (`LEAD_ID`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  ('LEAD_ID_1', 1, 'N'),
  ('LEAD_ID_2', 2, 'N'),
  ('LEAD_ID_3', 3, 'zz_other_3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Policy` (`Channel`, `AssignedToUser`, `G_CreatedUserRole`, `G_SourcingType`, `TPPI_CustomerId`, `ApplicationNumber`, `SubChannelID`, `ClientCode`, `REPLICATIONDATETIME`, `base_id`) VALUES
  ('Channel_1', 'AssignedToUser_1', '', 'G_SourcingType_1', 'TPPI_CustomerId_1', '1', '1', '1', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  ('Channel_2', 'AssignedToUser_2', '', 'G_SourcingType_2', 'TPPI_CustomerId_2', '2', '2', '2', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  ('Channel_3', 'AssignedToUser_3', 'zz_other_3', 'G_SourcingType_3', 'TPPI_CustomerId_3', '3', '3', '3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Referrer_Detail` (`Referrer_IdLG`, `Referrer_Id`, `Referrer_IdRM`, `ClientCode`, `CustomerId`, `Id`, `REPLICATIONDATETIME`) VALUES
  ('', '', 'Referrer_IdRM_1', '1', 'CustomerId_1', 'Id_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('', '', 'Referrer_IdRM_2', '2', 'CustomerId_2', 'Id_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('zz_other_3', 'zz_other_3', 'Referrer_IdRM_3', '3', 'CustomerId_3', 'Id_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_SubChannel` (`SegmentVertical`, `Channel`, `id`) VALUES
  ('SegmentVertical_1', 'Channel_1', '1'),
  ('SegmentVertical_2', 'Channel_2', '2'),
  ('SegmentVertical_3', 'Channel_3', '3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Lead` (`TSEBDRCode`, `SubChannel`, `Channel`, `SubSegment`, `BankVerifierID`, `MaxAppNo`, `BranchCodeName`, `CreatedDate`, `REPLICATIONDATETIME`) VALUES
  ('', '', 'Channel_1', 'SubSegment_1', 'BankVerifierID_1', '1', '', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('', '', 'Channel_2', 'SubSegment_2', 'BankVerifierID_2', '2', '', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('zz_other_3', 'zz_other_3', 'Channel_3', 'SubSegment_3', 'BankVerifierID_3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Policy` (`CreatedBy`, `ApplicationNumber`, `REPLICATIONDATETIME`) VALUES
  ('', '1', TIMESTAMP'2026-12-01 11:00:00'),
  ('', '2', TIMESTAMP'2026-12-01 12:00:00'),
  ('zz_other_3', '3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`channel_master` (`sub_channel_id`, `channel_name`, `sub_channel_name`) VALUES
  ('sub_channel_id_1', 'channel_name_1', 'sub_channel_name_1'),
  ('sub_channel_id_2', 'channel_name_2', 'sub_channel_name_2'),
  ('sub_channel_id_3', 'channel_name_3', 'sub_channel_name_3');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`employee_master` (`employee_code`, `sub_channel_id`, `emp_branch_code`, `i_branch_name`) VALUES
  ('employee_code_1', 'sub_channel_id_1', 'emp_branch_code_1', 'i_branch_name_1'),
  ('employee_code_2', 'sub_channel_id_2', 'emp_branch_code_2', 'i_branch_name_2'),
  ('employee_code_3', 'sub_channel_id_3', 'emp_branch_code_3', 'i_branch_name_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`agent_to_channel_temp` (`agent_code`, `sub_channel_id`) VALUES
  ('agent_code_1', 'sub_channel_id_1'),
  ('agent_code_2', 'sub_channel_id_2'),
  ('agent_code_3', 'sub_channel_id_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('internal_external_branchemployee_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'internal_external_branchemployee', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_DR_AGENTDETAILS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
