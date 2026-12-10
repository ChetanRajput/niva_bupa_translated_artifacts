-- Sample setup for dfr_info_ohi (jobs: dfr_info_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (`ID`, `is_deleted`, `etl_update_date`, `POLICY_GID`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV` (`ID`, `is_deleted`, `etl_update_date`, `BASE_TABLE_ID`, `VERSION`, `CREATION_TIMESTAMP`, `IS_SPLIT`, `GROSS_PREM_1_Y`, `GROSS_PREM_2_Y`, `MEMBER_CODE`, `GROSS_PREM_3_Y`, `GROSS_PREM_4_Y`, `GROSS_PREM_5_Y`, `NET_PREM_OTH_Y`) VALUES
  (1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1', '1', '2026-12-01 11:00:00', FALSE, 100, 'GROSS_PREM_2_Y_1', '1', 'GROSS_PREM_3_Y_1', 'GROSS_PREM_4_Y_1', 'GROSS_PREM_5_Y_1', 'NET_PREM_OTH_Y_1'),
  (2, 'N', TIMESTAMP'2026-12-01 12:00:00', '2', '2', '2026-12-01 12:00:00', TRUE, 200, 'GROSS_PREM_2_Y_2', '2', 'GROSS_PREM_3_Y_2', 'GROSS_PREM_4_Y_2', 'GROSS_PREM_5_Y_2', 'NET_PREM_OTH_Y_2'),
  (3, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3', '2026-12-01 13:00:00', FALSE, 300, 'GROSS_PREM_2_Y_3', '3', 'GROSS_PREM_3_Y_3', 'GROSS_PREM_4_Y_3', 'GROSS_PREM_5_Y_3', 'NET_PREM_OTH_Y_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBENEFITOSUPSERT_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `VERSION`, `MEMBER_CODE`, `RUN_DATE`, `CREATION_TIMESTAMP`, `NCB_ACCUMULATOR_AMOUNT`, `SAFEGUARD_PLUS_AMOUNT`, `OS_NET_PREM_2_Y`, `OS_NET_PREM_3_Y`, `OS_NET_PREM_1_Y`, `BOOSTER_PLUS_AMOUNT`, `OS_NET_PREM_4_Y`, `OS_NET_PREM_5_Y`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', '1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 100, 100, 'OS_NET_PREM_2_Y_1', 'OS_NET_PREM_3_Y_1', 'OS_NET_PREM_1_Y_1', 100, 'OS_NET_PREM_4_Y_1', 'OS_NET_PREM_5_Y_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', '2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 200, 200, 'OS_NET_PREM_2_Y_2', 'OS_NET_PREM_3_Y_2', 'OS_NET_PREM_1_Y_2', 200, 'OS_NET_PREM_4_Y_2', 'OS_NET_PREM_5_Y_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 300, 300, 'OS_NET_PREM_2_Y_3', 'OS_NET_PREM_3_Y_3', 'OS_NET_PREM_1_Y_3', 300, 'OS_NET_PREM_4_Y_3', 'OS_NET_PREM_5_Y_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRSAVINGUPSERT_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `VERSION`, `MEMBER_CODE`, `RUN_DATE`, `CREATION_TIMESTAMP`, `NET_PREM_2_YZ_2`, `NET_PREM_Z_2`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', '1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'NET_PREM_2_YZ_2_1', 'NET_PREM_Z_2_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', '2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'NET_PREM_2_YZ_2_2', 'NET_PREM_Z_2_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'NET_PREM_2_YZ_2_3', 'NET_PREM_Z_2_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`GID`, `is_deleted`, `etl_update_date`, `POLICY_NUMBER`, `APPLICATION_ID`, `VERSION`, `POLICY_SUB_STATUS`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'POLICY_NUMBER_1', 'APPLICATION_ID_1', '1', 'ACTIVE'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'POLICY_NUMBER_2', 'APPLICATION_ID_2', '2', 'ACTIVE'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'POLICY_NUMBER_3', 'APPLICATION_ID_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_finance_catalog`.`nivabupa_finance_curated`.`financialreceipt` (`application_number`, `mode_of_payment`, `transaction_date`, `source_application`) VALUES
  ('application_number_1', 'mode_of_payment_1', TIMESTAMP'2026-12-01 11:00:00', 'OHI'),
  ('application_number_2', 'mode_of_payment_2', TIMESTAMP'2026-12-01 12:00:00', 'OHI'),
  ('application_number_3', 'mode_of_payment_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_master` (`application_number`, `application_logged_date`, `customer_id`, `application_id`, `deletion_status`, `source_application`) VALUES
  ('application_number_1', TIMESTAMP'2026-12-01 11:00:00', 'customer_id_1', 'application_id_1', 'deletion_status_1', 'OHI'),
  ('application_number_2', TIMESTAMP'2026-12-01 12:00:00', 'customer_id_2', 'application_id_2', 'deletion_status_2', 'OHI'),
  ('application_number_3', TIMESTAMP'2026-12-01 13:00:00', 'customer_id_3', 'application_id_3', 'deletion_status_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (`policy_number`, `policy_status`, `policy_start_date`, `policy_end_date`, `policy_nol`, `plan_id`, `product_code`, `policy_tenure`, `agent_channel`, `policy_si`, `i_branch_code`, `policy_issuance_date`, `channel_name`, `business_model`, `agent_code`, `si_type`, `source_application`) VALUES
  ('policy_number_1', 'policy_status_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 100, 'plan_id_1', 'product_code_1', 100, 'agent_channel_1', 100, 'i_branch_code_1', TIMESTAMP'2026-12-01 11:00:00', 'channel_name_1', 'business_model_1', 'agent_code_1', 'si_type_1', 'OHI'),
  ('policy_number_2', 'policy_status_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 200, 'plan_id_2', 'product_code_2', 200, 'agent_channel_2', 200, 'i_branch_code_2', TIMESTAMP'2026-12-01 12:00:00', 'channel_name_2', 'business_model_2', 'agent_code_2', 'si_type_2', 'OHI'),
  ('policy_number_3', 'policy_status_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 300, 'plan_id_3', 'product_code_3', 300, 'agent_channel_3', 300, 'i_branch_code_3', TIMESTAMP'2026-12-01 13:00:00', 'channel_name_3', 'business_model_3', 'agent_code_3', 'si_type_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_product` (`policy_number`, `name_of_the_product`, `card_type_variant`, `product_name`, `product_version`, `product_name_desc`, `source_application`) VALUES
  ('policy_number_1', 'name_of_the_product_1', 'card_type_variant_1', 'product_name_1', 'product_version_1', 'product_name_desc_1', 'OHI'),
  ('policy_number_2', 'name_of_the_product_2', 'card_type_variant_2', 'product_name_2', 'product_version_2', 'product_name_desc_2', 'OHI'),
  ('policy_number_3', 'name_of_the_product_3', 'card_type_variant_3', 'product_name_3', 'product_version_3', 'product_name_desc_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('dfr_info_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'dfr_info', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_ATTACHED_POLICY_DATA_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
