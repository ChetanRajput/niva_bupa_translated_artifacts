-- Sample setup for policy_score_group_maximus (jobs: policy_score_group_maximus), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`DC_CITY` (`EDESC`, `CITY_CODE`) VALUES
  ('EDESC_1', '1'),
  ('EDESC_2', '2'),
  ('EDESC_3', '3');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CONTRACT` (`CONT_NO`, `CONT_YYMM`, `ISMHP`, `ISGCC`, `ISGCI`, `ISGHS`) VALUES
  ('CONT_NO_1', 'CONT_YYMM_1', 'ISMHP_1', 'ISGCC_1', 'ISGCI_1', 'ISGHS_1'),
  ('CONT_NO_2', 'CONT_YYMM_2', 'ISMHP_2', 'ISGCC_2', 'ISGCI_2', 'ISGHS_2'),
  ('CONT_NO_3', 'CONT_YYMM_3', 'ISMHP_3', 'ISGCC_3', 'ISGCI_3', 'ISGHS_3');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CUSTOMER_TBL` (`CONT_NO`, `CORR_CCITY_CODE`, `CORR_CSTATE_CODE`) VALUES
  ('CONT_NO_1', '1', '1'),
  ('CONT_NO_2', '2', '2'),
  ('CONT_NO_3', '3', '3');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE` (`EDESC`, `SYS_CODE`, `SYS_TYPE`) VALUES
  ('EDESC_1', '1', 'STATE'),
  ('EDESC_2', '2', 'PRODUCT_TYPE'),
  ('EDESC_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`policy_score_b2o` (`policy_number`, `final_score`) VALUES
  (1, 'final_score_1'),
  (2, 'final_score_2'),
  (3, 'final_score_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (`business_type`, `policy_number`, `master_policy_number`, `application_id`, `application_no`, `business_model`, `customer_id`, `cont_no`, `cont_yymm`, `renew_year_no`, `product_code`, `policy_issuance_date`, `port_flag`, `channel_name`, `sub_channel_name`, `source_application`, `net_premium`, `create_datetime_src`, `upd_datetime_src`, `replicationdatetime`, `is_master_policy`) VALUES
  ('business_type_1', 1, 'master_policy_number_1', 'application_id_1', 'application_no_1', 'business_model_1', 'customer_id_1', 'cont_no_1', 'cont_yymm_1', 'renew_year_no_1', 'product_code_1', TIMESTAMP'2026-12-01 11:00:00', FALSE, 'channel_name_1', 'sub_channel_name_1', 'MAXIMUS', 100, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'Y'),
  ('business_type_2', 2, 'master_policy_number_2', 'application_id_2', 'application_no_2', 'business_model_2', 'customer_id_2', 'cont_no_2', 'cont_yymm_2', 'renew_year_no_2', 'product_code_2', TIMESTAMP'2026-12-01 12:00:00', TRUE, 'channel_name_2', 'sub_channel_name_2', 'MAXIMUS', 200, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'Y'),
  ('business_type_3', 3, 'master_policy_number_3', 'application_id_3', 'application_no_3', 'business_model_3', 'customer_id_3', 'cont_no_3', 'cont_yymm_3', 'renew_year_no_3', 'product_code_3', TIMESTAMP'2026-12-01 13:00:00', FALSE, 'channel_name_3', 'sub_channel_name_3', 'zz_other_3', 300, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_score_group_maximus', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_score', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
