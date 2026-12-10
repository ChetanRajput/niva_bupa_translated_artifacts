-- Sample setup for policy_score_retail (jobs: policy_score_retail), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`BT_PLAN` (`PLAN_ID`, `PROD_TYPE`, `DEDUCT_AMOUNT`, `ACUTE_CARE_OPTED`, `PLAN_TYPE`, `CARD_TYPE`, `ADULT_COVERED`, `CHILD_COVERED`) VALUES
  ('PLAN_ID_1', 'IFMF', 100, 'ACUTE_CARE_OPTED_1', 'IFMF', 'F', 100, 100),
  ('PLAN_ID_2', 'IIPR', 200, 'ACUTE_CARE_OPTED_2', 'IFMF', 'F', 200, 200),
  ('PLAN_ID_3', 'zz_other_3', 300, 'ACUTE_CARE_OPTED_3', 'zz_other_3', 'zz_other_3', 300, 300);

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`DC_CITY` (`EDESC`, `CITY_CODE`) VALUES
  ('EDESC_1', '1'),
  ('EDESC_2', '2'),
  ('EDESC_3', '3');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`MR_CUSTOMER_TBL` (`CONT_NO`, `CORR_CCITY_CODE`, `CORR_CSTATE_CODE`) VALUES
  ('CONT_NO_1', '1', '1'),
  ('CONT_NO_2', '2', '2'),
  ('CONT_NO_3', '3', '3');

INSERT INTO `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE` (`EDESC`, `SYS_CODE`, `SYS_TYPE`) VALUES
  ('EDESC_1', '1', 'STATE'),
  ('EDESC_2', '2', 'STATE'),
  ('EDESC_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`geography_mapping` (`geography_rating`, `geography_key`) VALUES
  ('geography_rating_1', 'geography_key_1'),
  ('geography_rating_2', 'geography_key_2'),
  ('geography_rating_3', 'geography_key_3');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`policy_score_grid` (`product_ma`, `deductible_min_limit`, `deductible_max_limit`, `plan_type`, `si_min_limit`, `si_max_limit`, `port_flag`, `city_ma`, `channel`, `score`) VALUES
  ('product_ma_1', 1, 1, 'plan_type_1', '1', '1', 'Y', 'city_ma_1', 'OTHERS', 'score_1'),
  ('product_ma_2', 2, 2, 'plan_type_2', '2', '2', 'Y', 'city_ma_2', 'OTHERS', 'score_2'),
  ('product_ma_3', 3, 3, 'plan_type_3', '3', '3', 'zz_other_3', 'city_ma_3', 'zz_other_3', 'score_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`application_master` (`application_number`, `port_flag`, `create_datetime_src`, `source_application`) VALUES
  ('application_number_1', 'YES', TIMESTAMP'2026-12-01 11:00:00', 'source_application_1'),
  ('application_number_2', 'Y', TIMESTAMP'2026-12-01 12:00:00', 'source_application_2'),
  ('application_number_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'source_application_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_master` (`policy_number`, `business_type`, `master_policy_number`, `application_id`, `application_no`, `business_model`, `customer_id`, `cont_no`, `cont_yymm`, `renew_year_no`, `product_code`, `policy_issuance_date`, `channel_name`, `sub_channel_name`, `source_application`, `entity_name`, `net_premium`, `create_datetime_src`, `upd_datetime_src`, `replicationdatetime`, `policy_si`, `plan_id`) VALUES
  ('1', 'business_type_1', 'master_policy_number_1', 'application_id_1', 'application_no_1', 'B2C', 'customer_id_1', 'cont_no_1', 'cont_yymm_1', 'renew_year_no_1', 'product_code_1', TIMESTAMP'2026-12-01 11:00:00', 'channel_name_1', 'sub_channel_name_1', 'source_application_1', 'entity_name_1', 100, TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 1, 'plan_id_1'),
  ('2', 'business_type_2', 'master_policy_number_2', 'application_id_2', 'application_no_2', 'B2C', 'customer_id_2', 'cont_no_2', 'cont_yymm_2', 'renew_year_no_2', 'product_code_2', TIMESTAMP'2026-12-01 12:00:00', 'channel_name_2', 'sub_channel_name_2', 'source_application_2', 'entity_name_2', 200, TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 2, 'plan_id_2'),
  ('3', 'business_type_3', 'master_policy_number_3', 'application_id_3', 'application_no_3', 'zz_other_3', 'customer_id_3', 'cont_no_3', 'cont_yymm_3', 'renew_year_no_3', 'product_code_3', TIMESTAMP'2026-12-01 13:00:00', 'channel_name_3', 'sub_channel_name_3', 'source_application_3', 'entity_name_3', 300, TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 3, 'plan_id_3');

INSERT INTO `nivabupa_dev_sales_catalog`.`nivabupa_sales_curated`.`policy_product` (`si_type`, `product_name`, `policy_number`, `creation_date_and_time`, `last_updated_date_and_time`) VALUES
  ('Family First', 'product_name_1', '1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00'),
  ('Family First', 'product_name_2', '2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00'),
  ('zz_other_3', 'product_name_3', '3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('policy_score_retail', 'pid_1', 'root_pid_1', 'father_pid_1', 'policy_score', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
