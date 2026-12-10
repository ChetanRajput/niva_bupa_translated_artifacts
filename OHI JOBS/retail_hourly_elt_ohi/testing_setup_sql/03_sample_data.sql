-- Sample setup for retail_hourly_elt_ohi (jobs: retail_hourly_elt_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`OHI_INSURABLE_ENTITIES_BV` (`CODE`, `is_deleted`) VALUES
  ('1', 'N'),
  ('2', 'N'),
  ('3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (`CURRENT_QC_BUCKET_DESCR`, `PREVIOUS_BUCKET_DESCR`, `POLICY_GID`, `ID`, `is_deleted`) VALUES
  ('CURRENT_QC_BUCKET_DESCR_1', 'PREVIOUS_BUCKET_DESCR_1', '1', '1', 'N'),
  ('CURRENT_QC_BUCKET_DESCR_2', 'PREVIOUS_BUCKET_DESCR_2', '2', '2', 'N'),
  ('CURRENT_QC_BUCKET_DESCR_3', 'PREVIOUS_BUCKET_DESCR_3', '3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_QCBUCKETMOVEMENTHISTORY_BV` (`TIMESTAMP`, `TURNAROUND_TIME`, `BASE_TABLE_ID`, `is_deleted`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', '1', 'N'),
  (TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', '2', 'N'),
  (TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `CODE`, `APPLICATION_ID`, `GID`, `IND_LAST_APPROVED_VERSION`, `VERSION`, `is_deleted`, `STATUS`, `POLICY_NUMBER`, `LAST_UPDATED_DATE`, `OLDEST_MEMBER_ON_POLICY`, `RENEWAL_VERSION`) VALUES
  ('1', 1, 'APPLICATION_ID_1', '1', 'Y', 1, 'N', 'APPROVED', 'POLICY_NUMBER_1', TIMESTAMP'2026-12-01 11:00:00', '1', '1'),
  ('2', 2, 'APPLICATION_ID_2', '2', 'Y', 1, 'N', 'APPROVED', 'POLICY_NUMBER_2', TIMESTAMP'2026-12-01 12:00:00', '2', '2'),
  ('3', 3, 'APPLICATION_ID_3', '3', 'zz_other_3', 903, 'zz_other_3', 'zz_other_3', 'POLICY_NUMBER_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_DR_EMIRECORD_BV` (`BASE_TABLE_ID`, `is_deleted`) VALUES
  ('1', 'N'),
  ('2', 'N'),
  ('3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `is_deleted`, `RELA_ID_PERS`) VALUES
  ('1', 'N', '1'),
  ('2', 'N', '2'),
  ('3', 'zz_other_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICY_CONTR_PERIODS_BV` (`POLI_ID`, `START_DATE`, `END_DATE`, `is_deleted`) VALUES
  ('1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-10 11:03:02', 'N'),
  ('2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-10 11:03:02', 'N'),
  ('3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2001-01-04 00:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`DATE_OF_BIRTH`, `ID`, `is_deleted`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', '1', 'N'),
  (TIMESTAMP'2026-12-01 12:00:00', '2', 'N'),
  (TIMESTAMP'2026-12-01 13:00:00', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_finance_catalog`.`nivabupa_finance_curated`.`financialreceipt` (`application_number`, `receipt_date`, `receipt_id`, `last_updated_date_and_time`, `source_application`, `mode_of_payment`, `transaction_ref_num`) VALUES
  ('1', TIMESTAMP'2026-12-01 11:00:00', 'receipt_id_1', TIMESTAMP'2026-12-01 11:00:00', 'OHI', 'mode_of_payment_1', 'transaction_ref_num_1'),
  ('2', TIMESTAMP'2026-12-01 12:00:00', 'receipt_id_2', TIMESTAMP'2026-12-01 12:00:00', 'OHI', 'mode_of_payment_2', 'transaction_ref_num_2'),
  ('3', TIMESTAMP'2026-12-01 13:00:00', 'receipt_id_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', 'mode_of_payment_3', 'transaction_ref_num_3');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`entity_bank_master_login` (`application_form_id`, `application_id`, `bank_account_number`, `last_updated_date_and_time`, `application_number`, `source_application`) VALUES
  ('application_form_id_1', 'application_id_1', 'bank_account_number_1', TIMESTAMP'2026-12-01 11:00:00', 'application_number_1', 'OHI'),
  ('application_form_id_2', 'application_id_2', 'bank_account_number_2', TIMESTAMP'2026-12-01 12:00:00', 'application_number_2', 'OHI'),
  ('application_form_id_3', 'application_id_3', 'bank_account_number_3', TIMESTAMP'2026-12-01 13:00:00', 'application_number_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_master` (`application_form_id`, `application_id`, `application_number`, `application_logged_date`, `business_type`, `product_name`, `gross_premium`, `net_premium`, `create_datetime_src`, `upd_datetime_src`, `agent_code`, `employee_code`, `channel_name`, `sub_channel_name`, `e_branch_code`, `partner_fls`, `port_flag`, `prev_insurer_name`, `sp_code`, `policy_number`, `proposer_name`, `policy_nol`, `updated_date`, `source_application`, `replicationdatetime`) VALUES
  ('application_form_id_1', 'application_id_1', 'application_number_1', TIMESTAMP'2026-12-01 11:00:00', 'business_type_1', 'product_name_1', 100, 100, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'agent_code_1', 'employee_code_1', 'channel_name_1', 'sub_channel_name_1', 'e_branch_code_1', 'partner_fls_1', 'port_flag_1', 'prev_insurer_name_1', 'sp_code_1', 'policy_number_1', 'proposer_name_1', 100, TIMESTAMP'2026-12-01 11:00:00', 'OHI', TIMESTAMP'2026-12-01 11:00:00'),
  ('application_form_id_2', 'application_id_2', 'application_number_2', TIMESTAMP'2026-12-01 12:00:00', 'business_type_2', 'product_name_2', 200, 200, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'agent_code_2', 'employee_code_2', 'channel_name_2', 'sub_channel_name_2', 'e_branch_code_2', 'partner_fls_2', 'port_flag_2', 'prev_insurer_name_2', 'sp_code_2', 'policy_number_2', 'proposer_name_2', 200, TIMESTAMP'2026-12-01 12:00:00', 'OHI', TIMESTAMP'2026-12-01 12:00:00'),
  ('application_form_id_3', 'application_id_3', 'application_number_3', TIMESTAMP'2026-12-01 13:00:00', 'business_type_3', 'product_name_3', 300, 300, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'agent_code_3', 'employee_code_3', 'channel_name_3', 'sub_channel_name_3', 'e_branch_code_3', 'partner_fls_3', 'port_flag_3', 'prev_insurer_name_3', 'sp_code_3', 'policy_number_3', 'proposer_name_3', 300, TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_product` (`application_id`, `application_number`, `plan_variant`, `source_application`) VALUES
  ('application_id_1', 'application_number_1', 'plan_variant_1', 'OHI'),
  ('application_id_2', 'application_number_2', 'plan_variant_2', 'OHI'),
  ('application_id_3', 'application_number_3', 'plan_variant_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (`application_id`, `replicationdatetime`, `policy_issuance_date`, `source_application`) VALUES
  ('application_id_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'OHI'),
  ('application_id_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'OHI'),
  ('application_id_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('retail_hourly_elt_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'retail_hourly_elt', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
