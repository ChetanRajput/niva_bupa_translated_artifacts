-- Sample setup for policy_master_ohi (jobs: policy_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`ID`, `is_deleted`) VALUES
  ('1', 'N'),
  ('2', 'N'),
  ('3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_REFERENCE_SHEET_GLCHANNELVALUE_BV` (`CHANNELCODE`, `GLCHANNELCODE`) VALUES
  ('1', 'GLCHANNELCODE_1'),
  ('2', 'GLCHANNELCODE_2'),
  ('3', 'GLCHANNELCODE_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (`POLICY_GID`, `ID`, `CODE`, `IND_LAST_APPROVED_VERSION`, `POLICY_NUMBER`, `POLICY_SUB_STATUS`, `VERSION`, `STATUS`) VALUES
  ('1', '1', 'CODE_1', 'IND_LAST_APPROVED_VERSION_1', 'POLICY_NUMBER_1', 'POLICY_SUB_STATUS_1', 'VERSION_1', 'STATUS_1'),
  ('2', '2', 'CODE_2', 'IND_LAST_APPROVED_VERSION_2', 'POLICY_NUMBER_2', 'POLICY_SUB_STATUS_2', 'VERSION_2', 'STATUS_2'),
  ('3', '3', 'CODE_3', 'IND_LAST_APPROVED_VERSION_3', 'POLICY_NUMBER_3', 'POLICY_SUB_STATUS_3', 'VERSION_3', 'STATUS_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV` (`BASE_TABLE_ID`, `TIMESTAMP`, `EVENT_CODES`) VALUES
  ('1', TIMESTAMP'2026-12-01 11:00:00', 'CORR-POL-DOC-GEN'),
  ('2', TIMESTAMP'2026-12-01 12:00:00', 'CORR-POL-DOC-GEN'),
  ('3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (`UIN`, `PRODUCT_ID`, `ID`, `is_deleted`, `etl_update_date`) VALUES
  ('UIN_1', 'PRODUCT_ID_1', '1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('UIN_2', 'PRODUCT_ID_2', '2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('UIN_3', 'PRODUCT_ID_3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (`POEP_ID`, `AMOUNT`, `is_deleted`, `PARA_ID`, `START_DATE`, `etl_update_date`) VALUES
  ('1', 100, 'N', 100, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 200, 'N', 200, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 300, 'zz_other_3', 300, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`RENEWAL_VERSION`, `APPLICATION_ID`, `POLICY_NUMBER`, `VERSION`, `is_deleted`, `STATUS`, `CODE`, `IND_LAST_APPROVED_VERSION`, `ID`, `CREATION_DATE`, `POLICY_TRANSACTION_TYPE`, `POLICY_SUB_STATUS`, `POLICY_TERM`, `PORTABILITY_OPTED_DESCR`, `POLICY_FREQUENCY_DESCR`, `CHILD_COVERED`, `ADULTS_COVERED`, `CHANNEL_DESCR`, `LAST_UPDATED_DATE`, `BRANCH`, `BRANCH_DESCR`, `etl_update_date`, `GID`, `CHANNEL`) VALUES
  ('1', '99999999999999', '1', 1, 'N', 'APPROVED', 1, 'Y', 1, TIMESTAMP'2026-12-01 11:00:00', 'REINSTATEMENT', 'CANCELLED', '1', 'Yes', 'POLICY_FREQUENCY_DESCR_1', 100, 100, 'CHANNEL_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', 'BRANCH_1', 'BRANCH_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', '1', '1'),
  ('2', '81101598135', '2', 1, 'N', 'APPROVED', 2, 'Y', 2, TIMESTAMP'2026-12-01 12:00:00', 'REINSTATEMENT', 'CANCELLED', '2', 'Yes', 'POLICY_FREQUENCY_DESCR_2', 200, 200, 'CHANNEL_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', 'BRANCH_2', 'BRANCH_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', '2', '2'),
  ('3', 'zz_other_3', '3', 903, 'zz_other_3', 'zz_other_3', 3, 'zz_other_3', 3, TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', 'zz_other_3', '3', 'zz_other_3', 'POLICY_FREQUENCY_DESCR_3', 300, 300, 'CHANNEL_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', 'BRANCH_3', 'BRANCH_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (`BASE_TABLE_ID`, `COVERAGE_TYPE_DESCR`, `START_DATE`, `END_DATE`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  (1, 'COVERAGE_TYPE_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-10 14:23:14', 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, 'COVERAGE_TYPE_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-10 14:23:14', 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, 'COVERAGE_TYPE_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV` (`BASE_TABLE_ID`, `START_DATE`, `POLICY_SETTLEMENT_DATE`, `is_deleted`, `etl_update_date`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  (2, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  (3, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (`BASE_TABLE_ID`, `START_DATE`, `AGENT_CODE`, `AM_RM_CODE`, `AM_RM_NAME`, `TELESALES_CODE`, `TELESALES_NAME`, `END_DATE`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', '1', 'AM_RM_CODE_1', 'AM_RM_NAME_1', 'TELESALES_CODE_1', 'TELESALES_NAME_1', TIMESTAMP'2026-12-10 14:23:14', 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, TIMESTAMP'2026-12-01 12:00:00', '2', 'AM_RM_CODE_2', 'AM_RM_NAME_2', 'TELESALES_CODE_2', 'TELESALES_NAME_2', TIMESTAMP'2026-12-10 14:23:14', 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, TIMESTAMP'2026-12-01 13:00:00', '3', 'AM_RM_CODE_3', 'AM_RM_NAME_3', 'TELESALES_CODE_3', 'TELESALES_NAME_3', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV` (`BASE_TABLE_ID`, `START_DATE`, `AGENT_CODE`, `LG_CODE`, `LG_NAME`, `SP_CODE`, `SP_NAME`, `BRANCH_NAME`, `BRANCH_CODE`, `BANK_CUSTOMER_ID`, `AM_RM_CODE`, `END_DATE`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', 'AGENT_CODE_1', 'LG_CODE_1', 'LG_NAME_1', 'SP_CODE_1', 'SP_NAME_1', 'BRANCH_NAME_1', 'BRANCH_CODE_1', 'BANK_CUSTOMER_ID_1', 'AM_RM_CODE_1', TIMESTAMP'2026-12-10 14:23:14', 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, TIMESTAMP'2026-12-01 12:00:00', 'AGENT_CODE_2', 'LG_CODE_2', 'LG_NAME_2', 'SP_CODE_2', 'SP_NAME_2', 'BRANCH_NAME_2', 'BRANCH_CODE_2', 'BANK_CUSTOMER_ID_2', 'AM_RM_CODE_2', TIMESTAMP'2026-12-10 14:23:14', 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, TIMESTAMP'2026-12-01 13:00:00', 'AGENT_CODE_3', 'LG_CODE_3', 'LG_NAME_3', 'SP_CODE_3', 'SP_NAME_3', 'BRANCH_NAME_3', 'BRANCH_CODE_3', 'BANK_CUSTOMER_ID_3', 'AM_RM_CODE_3', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_EMIRECORD_BV` (`EMI_PROVIDER_NAME`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  ('EMI_PROVIDER_NAME_1', 1, 'N'),
  ('EMI_PROVIDER_NAME_2', 2, 'N'),
  ('EMI_PROVIDER_NAME_3', 3, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_POLICYCANCELLATIONDETAILS_BV` (`REASON_FOR_CANCELLATION`, `CANC_EFFECTIVE_DATE`, `DATE_OF_REQUEST`, `BASE_TABLE_ID`, `is_deleted`, `etl_update_date`) VALUES
  ('REASON_FOR_CANCELLATION_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 1, 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('REASON_FOR_CANCELLATION_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 2, 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('REASON_FOR_CANCELLATION_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `is_deleted`, `RELA_ID_PERS`, `START_DATE`, `etl_update_date`, `base_id`) VALUES
  (1, 'N', '1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, 'N', '2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, 'zz_other_3', '3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (`POLI_ID`, `START_DATE`, `END_DATE`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-10 14:23:14', 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-10 14:23:14', 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`ID`, `POLI_ID`, `is_deleted`, `LAST_UPDATED_DATE`, `AGE`, `INSE_ID`, `etl_update_date`, `base_id`) VALUES
  ('1', 1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1', '1', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  ('2', 2, 'N', TIMESTAMP'2026-12-01 12:00:00', '2', '2', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  ('3', 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`ID`, `POEN_ID`, `is_deleted`, `START_DATE`, `ENPR_ID`, `etl_update_date`) VALUES
  ('1', '1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`CODE`, `ID`, `is_deleted`, `FIRST_NAME`, `NAME`, `etl_update_date`, `base_id`) VALUES
  ('CODE_1', '1', 'N', 'FIRST_NAME_1', 'NAME_1', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  ('CODE_2', '2', 'N', 'FIRST_NAME_2', 'NAME_2', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  ('CODE_3', '3', 'zz_other_3', 'FIRST_NAME_3', 'NAME_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Policy` (`ApplicationNumber`, `SubChannelID`) VALUES
  ('1', '1'),
  ('2', '2'),
  ('3', '3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_SubChannel` (`SegmentVertical`, `Channel`, `id`) VALUES
  ('SegmentVertical_1', 'Channel_1', '1'),
  ('SegmentVertical_2', 'Channel_2', '2'),
  ('SegmentVertical_3', 'Channel_3', '3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Lead` (`TSEBDRCode`, `SubChannel`, `Channel`, `SubSegment`, `BankVerifierID`, `MaxAppNo`, `BranchCodeName`, `CreatedDate`) VALUES
  ('TSEBDRCode_1', 'SubChannel_1', 'Channel_1', 'SubSegment_1', 'BankVerifierID_1', '1', '', TIMESTAMP'2026-12-01 11:00:00'),
  ('TSEBDRCode_2', 'SubChannel_2', 'Channel_2', 'SubSegment_2', 'BankVerifierID_2', '2', '', TIMESTAMP'2026-12-01 12:00:00'),
  ('TSEBDRCode_3', 'SubChannel_3', 'Channel_3', 'SubSegment_3', 'BankVerifierID_3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`channel_master` (`sub_channel_id`, `channel_name`, `sub_channel_name`) VALUES
  ('sub_channel_id_1', 'channel_name_1', 'sub_channel_name_1'),
  ('sub_channel_id_2', 'channel_name_2', 'sub_channel_name_2'),
  ('sub_channel_id_3', 'channel_name_3', 'sub_channel_name_3');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`employee_master` (`employee_code`, `sub_channel_id`, `emp_branch_code`, `i_branch_name`, `logical_unit_code`) VALUES
  ('employee_code_1', 'sub_channel_id_1', 'emp_branch_code_1', 'i_branch_name_1', 'logical_unit_code_1'),
  ('employee_code_2', 'sub_channel_id_2', 'emp_branch_code_2', 'i_branch_name_2', 'logical_unit_code_2'),
  ('employee_code_3', 'sub_channel_id_3', 'emp_branch_code_3', 'i_branch_name_3', 'logical_unit_code_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`agent_to_channel_temp` (`agent_code`, `sub_channel_id`) VALUES
  ('agent_code_1', 'sub_channel_id_1'),
  ('agent_code_2', 'sub_channel_id_2'),
  ('agent_code_3', 'sub_channel_id_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_premium` (`policy_no`, `transaction_date`, `net_premium`, `gross_premium`, `source_application`) VALUES
  ('policy_no_1', TIMESTAMP'2026-12-01 11:00:00', 100, 100, 'OHI'),
  ('policy_no_2', TIMESTAMP'2026-12-01 12:00:00', 200, 200, 'OHI'),
  ('policy_no_3', TIMESTAMP'2026-12-01 13:00:00', 300, 300, 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_master_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
