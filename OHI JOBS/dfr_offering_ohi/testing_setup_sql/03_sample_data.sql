-- Sample setup for dfr_offering_ohi (jobs: dfr_offering_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_BV` (`ID`, `is_deleted`, `etl_update_date`, `POLICY_GID`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRBASEUPSERT_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `VERSION`, `CREATION_TIMESTAMP`, `GROSS_PREM_1_Y`, `NET_PREM_1_Y`, `GROSS_PREM_2_Y`, `NET_PREM_2_Y`, `GROSS_PREM_3_Y`, `NET_PREM_3_Y`, `GROSS_PREM_4_Y`, `GROSS_PREM_5_Y`, `MEMBER_CODE`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', '2026-12-01 11:00:00', 'GROSS_PREM_1_Y_1', 'NET_PREM_1_Y_1', 'GROSS_PREM_2_Y_1', 'NET_PREM_2_Y_1', 'GROSS_PREM_3_Y_1', 'NET_PREM_3_Y_1', 'GROSS_PREM_4_Y_1', 'GROSS_PREM_5_Y_1', '1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', '2026-12-01 12:00:00', 'GROSS_PREM_1_Y_2', 'NET_PREM_1_Y_2', 'GROSS_PREM_2_Y_2', 'NET_PREM_2_Y_2', 'GROSS_PREM_3_Y_2', 'NET_PREM_3_Y_2', 'GROSS_PREM_4_Y_2', 'GROSS_PREM_5_Y_2', '2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', '2026-12-01 13:00:00', 'GROSS_PREM_1_Y_3', 'NET_PREM_1_Y_3', 'GROSS_PREM_2_Y_3', 'NET_PREM_2_Y_3', 'GROSS_PREM_3_Y_3', 'NET_PREM_3_Y_3', 'GROSS_PREM_4_Y_3', 'GROSS_PREM_5_Y_3', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_ATTACHEDDATADFRUPSELLPREMIUMUPSERT_` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `VERSION`, `MEMBER_CODE`, `RUN_DATE`, `CREATION_TIMESTAMP`, `UPSELL_FLAG`, `UPSELL_NET_PREM_1_Y`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', '1', '1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'UPSELL_FLAG_1', 'UPSELL_NET_PREM_1_Y_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', '2', '2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'UPSELL_FLAG_2', 'UPSELL_NET_PREM_1_Y_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3', '3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'UPSELL_FLAG_3', 'UPSELL_NET_PREM_1_Y_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_ATTACHED_POLICY_DATA_DR_RENEWALSUPSELLANALYTICS_BV` (`BASE_TABLE_ID`, `is_deleted`, `etl_update_date`, `CREATED_TIMESTAMP`, `MINIMUM_SIOFFER`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'MINIMUM_SIOFFER_1'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'MINIMUM_SIOFFER_2'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'MINIMUM_SIOFFER_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`GID`, `is_deleted`, `etl_update_date`, `POLICY_NUMBER`, `APPLICATION_ID`, `VERSION`, `POLICY_SUB_STATUS`) VALUES
  ('1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'POLICY_NUMBER_1', 'APPLICATION_ID_1', '1', 'ACTIVE'),
  ('2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'POLICY_NUMBER_2', 'APPLICATION_ID_2', '2', 'ACTIVE'),
  ('3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'POLICY_NUMBER_3', 'APPLICATION_ID_3', '3', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('dfr_offering_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'dfr_offering', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_ATTACHED_POLICY_DATA_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
