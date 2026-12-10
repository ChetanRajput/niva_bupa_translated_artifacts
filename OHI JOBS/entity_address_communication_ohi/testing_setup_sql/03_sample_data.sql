-- Sample setup for entity_address_communication_ohi (jobs: entity_address_communication_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICIES_BV` (`ID`, `CODE`, `APPLICATION_ID`, `CREATION_DATE`, `LAST_UPDATED_DATE`, `IND_LAST_APPROVED_VERSION`, `VERSION`, `is_deleted`, `etl_update_date`, `RENEWAL_VERSION`) VALUES
  (1, 'CODE_1', '99999999999999', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'Y', 1, 'N', TIMESTAMP'2026-12-01 11:00:00', '1'),
  (2, 'CODE_2', '99999999999999', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'Y', 1, 'N', TIMESTAMP'2026-12-01 12:00:00', '2'),
  (3, 'CODE_3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', 903, 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`POL_POLICYHOLDERS_BV` (`POLI_ID`, `RELA_ID_PERS`, `is_deleted`, `etl_update_date`, `base_id`) VALUES
  (1, '1', 'N', TIMESTAMP'2026-12-01 11:00:00', 'base_id_1'),
  (2, '2', 'N', TIMESTAMP'2026-12-01 12:00:00', 'base_id_2'),
  (3, '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00', 'base_id_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESSES_BV` (`PINCODE_ADDRESS`, `CITY`, `DISTRICT_ADDRESS`, `PINCODE_ADDRESS_DESCR`, `ADDITIONAL_PART_1`, `ADDITIONAL_PART_2`, `ADDITIONAL_PART_3`, `ADDITIONAL_PART_4`, `ADDITIONAL_PART_5`, `RELA_ID`, `is_deleted`, `ADTY_ID`, `etl_update_date`) VALUES
  ('PINCODE_ADDRESS_1', 'CITY_1', 'DISTRICT_ADDRESS_1', 'PINCODE_ADDRESS_DESCR_1', 'ADDITIONAL_PART_1_1', 'ADDITIONAL_PART_2_1', 'ADDITIONAL_PART_3_1', 'ADDITIONAL_PART_4_1', 'ADDITIONAL_PART_5_1', '1', 'N', 'ADTY_ID_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('PINCODE_ADDRESS_2', 'CITY_2', 'DISTRICT_ADDRESS_2', 'PINCODE_ADDRESS_DESCR_2', 'ADDITIONAL_PART_1_2', 'ADDITIONAL_PART_2_2', 'ADDITIONAL_PART_3_2', 'ADDITIONAL_PART_4_2', 'ADDITIONAL_PART_5_2', '2', 'N', 'ADTY_ID_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('PINCODE_ADDRESS_3', 'CITY_3', 'DISTRICT_ADDRESS_3', 'PINCODE_ADDRESS_DESCR_3', 'ADDITIONAL_PART_1_3', 'ADDITIONAL_PART_2_3', 'ADDITIONAL_PART_3_3', 'ADDITIONAL_PART_4_3', 'ADDITIONAL_PART_5_3', '3', 'zz_other_3', 'ADTY_ID_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_ADDRESS_TYPES_BV` (`ID`, `CODE`, `is_deleted`) VALUES
  ('ID_1', 'CURRENT', 'N'),
  ('ID_2', 'zz_other_2', 'zz_other_2'),
  ('ID_3', 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`.`REL_RELATIONS_BV` (`CODE`, `CITIZENSHIP_COUNTRY_DESCR`, `CITIZENSHIP_COUNTRY`, `ID`, `is_deleted`, `etl_update_date`) VALUES
  ('CODE_1', 'CITIZENSHIP_COUNTRY_DESCR_1', 'CITIZENSHIP_COUNTRY_1', '1', 'N', TIMESTAMP'2026-12-01 11:00:00'),
  ('CODE_2', 'CITIZENSHIP_COUNTRY_DESCR_2', 'CITIZENSHIP_COUNTRY_2', '2', 'N', TIMESTAMP'2026-12-01 12:00:00'),
  ('CODE_3', 'CITIZENSHIP_COUNTRY_DESCR_3', 'CITIZENSHIP_COUNTRY_3', '3', 'zz_other_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('entity_address_communication_ohi', 'pid_1', 'root_pid_1', 'father_pid_1', 'entity_address_communication', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ohi_orchestrator` (`last_load_date`, `active_flag`, `t_schema_name`, `t_table_name`) VALUES
  (TIMESTAMP'2026-12-01 11:00:00', 1, 'OHI_POLICY', 'POL_POLICIES_BV'),
  (TIMESTAMP'2026-12-01 12:00:00', 1, 'OHI_POLICY', 'POL_POLICYHOLDERS_BV'),
  (TIMESTAMP'2026-12-01 13:00:00', 903, 'zz_other_3', 'zz_other_3');
