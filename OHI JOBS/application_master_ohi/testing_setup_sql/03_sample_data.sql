-- Sample setup for application_master_ohi (jobs: application_master_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`FIN_REGISTRATIONS_BV` (`APPLICATION_ID`, `PAPER_REMITTANCE_CODE`, `BANK_ACCOUNT_NUMBER`, `LAST_UPDATED_DATE`, `is_deleted`) VALUES
  ('APPLICATION_ID_1', 'PAPER_REMITTANCE_CODE_1', 'BANK_ACCOUNT_NUMBER_1', TIMESTAMP'2026-12-01 11:00:00', 'N'),
  ('APPLICATION_ID_2', 'PAPER_REMITTANCE_CODE_2', 'BANK_ACCOUNT_NUMBER_2', TIMESTAMP'2026-12-01 12:00:00', 'N'),
  ('APPLICATION_ID_3', 'PAPER_REMITTANCE_CODE_3', 'BANK_ACCOUNT_NUMBER_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`CODE`, `is_deleted`, `ID`) VALUES
  ('1', 'N', 'ID_1'),
  ('2', 'N', 'ID_2'),
  ('3', 'zz_other_3', 'ID_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`PAS_PRODUCTS_BV` (`CODE`, `ID`, `is_deleted`) VALUES
  ('CODE_1', '1', 'N'),
  ('CODE_2', '2', 'N'),
  ('CODE_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_AGENTS_BV` (`CODE`, `FIRST_NAME`, `MIDDLE_NAME`, `is_deleted`, `etl_update_date`) VALUES
  ('1', 'FIRST_NAME_1', 'MIDDLE_NAME_1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'FIRST_NAME_2', 'MIDDLE_NAME_2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'FIRST_NAME_3', 'MIDDLE_NAME_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (`POLICY_GID`, `is_deleted`, `ID`, `CURRENT_QC_BUCKET_DESCR`, `PREVIOUS_BUCKET_DESCR`, `etl_update_date`) VALUES
  ('1', 'N', '1', 'CURRENT_QC_BUCKET_DESCR_1', 'PREVIOUS_BUCKET_DESCR_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', '2', 'CURRENT_QC_BUCKET_DESCR_2', 'PREVIOUS_BUCKET_DESCR_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', '3', 'CURRENT_QC_BUCKET_DESCR_3', 'PREVIOUS_BUCKET_DESCR_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_DISCDETAILS_BV` (`BASE_TABLE_ID`, `is_deleted`, `EXC_STATUS_DESCR`, `etl_update_date`) VALUES
  ('1', 'N', 'EXC_STATUS_DESCR_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', 'EXC_STATUS_DESCR_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', 'EXC_STATUS_DESCR_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_POLEVENTHISTORY_BV` (`BASE_TABLE_ID`, `is_deleted`, `EVENT_CODES`, `etl_update_date`) VALUES
  ('1', 'N', 'CORR-CASE-CD', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 'N', 'CORR-CASE-CD', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 'zz_other_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV` (`TIMESTAMP`, `TURNAROUND_TIME`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '1', 'N'),
  (TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '2', 'N'),
  (TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLLMENT_PRODUCTS_BV` (`CODE`, `ID`, `is_deleted`, `base_id`) VALUES
  ('CODE_1', 1, 'N', 'base_id_1'),
  ('CODE_2', 2, 'N', 'base_id_2'),
  ('CODE_3', 3, 'zz_other_3', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ENROLL_PRODUCT_DETAILS_BV` (`ENPR_ID`, `is_deleted`, `PROD_ID`) VALUES
  (1, 'N', '1'),
  (2, 'N', '2'),
  (3, 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_PARAMETER_VALUES_BV` (`POEP_ID`, `AMOUNT`, `is_deleted`, `PARA_ID`, `START_DATE`, `etl_update_date`) VALUES
  ('1', 100, 'N', 100, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', 200, 'N', 200, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', 300, 'zz_other_3', 300, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`RENEWAL_VERSION`, `APPLICATION_ID`, `is_deleted`, `VERSION`, `ID`, `CODE`, `SOURCING_PREMIUM_AMOUNT`, `PAYMENT_AMOUNT`, `TOTAL_PREM_INC_PED`, `UW_CALC_PREMIUM_AMOUNT`, `PREMIUM_AMOUNT`, `POLICY_SUB_STATUS`, `STATUS`, `BRANCH`, `BRANCH_DESCR`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `POLICY_NUMBER`, `EPOLICY_CONSENT`, `PORTABILITY_OPTED_DESCR`, `CHILD_COVERED`, `ADULTS_COVERED`, `UW_REMARK_MESSAGE`, `CHANNEL_DESCR`, `etl_update_date`, `OLDEST_MEMBER_ON_POLICY`, `GID`, `IND_LAST_APPROVED_VERSION`) VALUES
  ('1', 99999999999999, 'N', 1, 1, 1, 100, 100, 100, 100, 100, 'CANCELLED', 'APPROVED', 'BRANCH_1', 'BRANCH_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'POLICY_NUMBER_1', 'EPOLICY_CONSENT_1', 'PORTABILITY_OPTED_DESCR_1', 100, 100, 'UW_REMARK_MESSAGE_1', 'CHANNEL_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', '1', '1', 'Y'),
  ('2', 99999999999999, 'N', 1, 2, 2, 200, 200, 200, 200, 200, 'CANCELLED', 'APPROVED', 'BRANCH_2', 'BRANCH_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'POLICY_NUMBER_2', 'EPOLICY_CONSENT_2', 'PORTABILITY_OPTED_DESCR_2', 200, 200, 'UW_REMARK_MESSAGE_2', 'CHANNEL_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', '2', '2', 'Y'),
  ('3', 903, 'zz_other_3', 903, 3, 3, 300, 300, 300, 300, 300, '903', 'zz_other_3', 'BRANCH_3', 'BRANCH_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'POLICY_NUMBER_3', 'EPOLICY_CONSENT_3', 'PORTABILITY_OPTED_DESCR_3', 300, 300, 'UW_REMARK_MESSAGE_3', 'CHANNEL_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_COVERAGETYPE_BV` (`BASE_TABLE_ID`, `COVERAGE_TYPE_DESCR`, `START_DATE`, `END_DATE`, `is_deleted`, `base_id`, `etl_update_date`) VALUES
  (1, 'COVERAGE_TYPE_DESCR_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-10 10:58:41', 'N', 'base_id_1', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 'COVERAGE_TYPE_DESCR_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-10 10:58:41', 'N', 'base_id_2', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 'COVERAGE_TYPE_DESCR_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', 'base_id_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DF_POLICYSETTLEMENTDATE_BV` (`BASE_TABLE_ID`, `POLICY_SETTLEMENT_DATE`, `is_deleted`, `START_DATE`, `etl_update_date`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, TIMESTAMP'2026-12-01 12:00:00', 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_AGENTDETAILS_BV` (`BASE_TABLE_ID`, `START_DATE`, `AGENT_CODE`, `AM_RM_CODE`, `AM_RM_NAME`, `TELESALES_CODE`, `TELESALES_NAME`, `END_DATE`, `is_deleted`, `base_id`, `etl_update_date`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', '1', 'AM_RM_CODE_1', 'AM_RM_NAME_1', 'TELESALES_CODE_1', 'TELESALES_NAME_1', TIMESTAMP'2026-12-10 10:58:41', 'N', 'base_id_1', TIMESTAMP'2026-12-01 11:00:00'),
  (2, TIMESTAMP'2026-12-01 12:00:00', '2', 'AM_RM_CODE_2', 'AM_RM_NAME_2', 'TELESALES_CODE_2', 'TELESALES_NAME_2', TIMESTAMP'2026-12-10 10:58:41', 'N', 'base_id_2', TIMESTAMP'2026-12-01 12:00:00'),
  (3, TIMESTAMP'2026-12-01 13:00:00', '3', 'AM_RM_CODE_3', 'AM_RM_NAME_3', 'TELESALES_CODE_3', 'TELESALES_NAME_3', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', 'base_id_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_BANCADETAIL_BV` (`BASE_TABLE_ID`, `START_DATE`, `AGENT_CODE`, `LG_CODE`, `LG_NAME`, `SP_CODE`, `SP_NAME`, `BRANCH_NAME`, `BRANCH_CODE`, `BANK_CUSTOMER_ID`, `END_DATE`, `is_deleted`, `base_id`, `etl_update_date`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', '1', 'LG_CODE_1', 'LG_NAME_1', 'SP_CODE_1', 'SP_NAME_1', 'BRANCH_NAME_1', 'BRANCH_CODE_1', 'BANK_CUSTOMER_ID_1', TIMESTAMP'2026-12-10 10:58:41', 'N', 'base_id_1', TIMESTAMP'2026-12-01 11:00:00'),
  (2, TIMESTAMP'2026-12-01 12:00:00', '2', 'LG_CODE_2', 'LG_NAME_2', 'SP_CODE_2', 'SP_NAME_2', 'BRANCH_NAME_2', 'BRANCH_CODE_2', 'BANK_CUSTOMER_ID_2', TIMESTAMP'2026-12-10 10:58:41', 'N', 'base_id_2', TIMESTAMP'2026-12-01 12:00:00'),
  (3, TIMESTAMP'2026-12-01 13:00:00', '3', 'LG_CODE_3', 'LG_NAME_3', 'SP_CODE_3', 'SP_NAME_3', 'BRANCH_NAME_3', 'BRANCH_CODE_3', 'BANK_CUSTOMER_ID_3', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3', 'base_id_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_EMIRECORD_BV` (`EMI_PROVIDER_NAME`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  ('EMI_PROVIDER_NAME_1', 1, 'N'),
  ('EMI_PROVIDER_NAME_2', 2, 'N'),
  ('EMI_PROVIDER_NAME_3', 3, 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `RELA_ID_PERS`, `is_deleted`, `START_DATE`, `etl_update_date`) VALUES
  (1, '1', 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  (2, '2', 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  (3, '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (`POLI_ID`, `START_DATE`, `END_DATE`, `is_deleted`) VALUES
  (1, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-10 10:58:41', 'N'),
  (2, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-10 10:58:41', 'N'),
  (3, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_BV` (`POLI_ID`, `DAY_1_PED_LOADING_AMOUNT`, `is_deleted`, `ID`, `LAST_UPDATED_DATE`, `INSE_ID`, `base_id`, `etl_update_date`) VALUES
  (1, 100, 'N', '1', TIMESTAMP'2026-12-01 11:00:00', 'INSE_ID_1', 'base_id_1', TIMESTAMP'2026-12-01 11:00:00'),
  (2, 200, 'N', '2', TIMESTAMP'2026-12-01 12:00:00', 'INSE_ID_2', 'base_id_2', TIMESTAMP'2026-12-01 12:00:00'),
  (3, 300, 'zz_other_3', '3', TIMESTAMP'2026-12-01 13:00:00', 'INSE_ID_3', 'base_id_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLLMENTS_DR_PORTABILITYPOLICYDETAILS_BV` (`PREVIOUS_INSURER`, `POLICY_START_DATE`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  ('PREVIOUS_INSURER_1', TIMESTAMP'2026-12-01 11:00:00', '1', 'N'),
  ('PREVIOUS_INSURER_2', TIMESTAMP'2026-12-01 12:00:00', '2', 'N'),
  ('PREVIOUS_INSURER_3', TIMESTAMP'2026-12-01 13:00:00', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_ENROLL_PRODUCTS_BV` (`ID`, `POEN_ID`, `ENPR_ID`, `is_deleted`, `START_DATE`, `etl_update_date`) VALUES
  ('1', '1', 1, 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '2', 2, 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', '3', 3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`CODE`, `FIRST_NAME`, `NAME`, `ID`, `is_deleted`, `etl_update_date`) VALUES
  ('CODE_1', 'FIRST_NAME_1', 'NAME_1', '1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('CODE_2', 'FIRST_NAME_2', 'NAME_2', '2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('CODE_3', 'FIRST_NAME_3', 'NAME_3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_DR_BANKINFO_BV` (`BANK_ACC_NUMBER`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  ('BANK_ACC_NUMBER_1', '1', 'N'),
  ('BANK_ACC_NUMBER_2', '2', 'N'),
  ('BANK_ACC_NUMBER_3', '3', 'zz_other_3');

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

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`employee_master` (`employee_code`, `logical_unit_code`, `sub_channel_id`) VALUES
  ('employee_code_1', 'logical_unit_code_1', 'sub_channel_id_1'),
  ('employee_code_2', 'logical_unit_code_2', 'sub_channel_id_2'),
  ('employee_code_3', 'logical_unit_code_3', 'sub_channel_id_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`agent_to_channel_temp` (`agent_code`, `sub_channel_id`) VALUES
  ('agent_code_1', 'sub_channel_id_1'),
  ('agent_code_2', 'sub_channel_id_2'),
  ('agent_code_3', 'sub_channel_id_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('application_master_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'application_master', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_DR_AGENTDETAILS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
