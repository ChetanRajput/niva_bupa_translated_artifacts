-- Sample setup for internal_external_branchemployee_cypher_1 (jobs: internal_external_branchemployee_cypher_1), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_cypher_catalog`.`nivabupa_cypher_raw`.`cypher_merged_tbl` (`pivotal_appid`, `application_number`, `create_datetime_src`, `coinumber`, `master_policy_number`, `lg_code`, `lg_name`, `rm_code`, `sm_code`, `bdr_code`, `partner_fls`, `upd_datetime_src`, `replicationdatetime`, `segment`, `subsegment`, `agent_code`, `banca_branch_code`, `branchcode`, `sp_code`, `partner_code`, `sublgcode`, `business_segment`, `lgsp_code`, `bdrorrm_code`, `customer_id`, `supervisor_code`, `mailto`, `mail_senton`, `mailsubject`, `sendto`, `senton`, `lccode`, `rapc`, `supervisor_name`, `creation_date_and_time`) VALUES
  ('pivotal_appid_1', 'application_number_1', TIMESTAMP'2026-12-01 11:00:00', '', 'master_policy_number_1', 'lg_code_1', 'lg_name_1', 'rm_code_1', 'sm_code_1', 'bdr_code_1', 'partner_fls_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'segment_1', 'subsegment_1', 'agent_code_1', '1', 'branchcode_1', 'sp_code_1', 'partner_code_1', 'sublgcode_1', 'business_segment_1', 'lgsp_code_1', 'bdrorrm_code_1', 'customer_id_1', 'supervisor_code_1', 'mailto_1', 'mail_senton_1', 'mailsubject_1', 'sendto_1', 'senton_1', 'lccode_1', 'rapc_1', 'supervisor_name_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('pivotal_appid_2', 'application_number_2', TIMESTAMP'2026-12-01 12:00:00', '', 'master_policy_number_2', 'lg_code_2', 'lg_name_2', 'rm_code_2', 'sm_code_2', 'bdr_code_2', 'partner_fls_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'segment_2', 'subsegment_2', 'agent_code_2', '2', 'branchcode_2', 'sp_code_2', 'partner_code_2', 'sublgcode_2', 'business_segment_2', 'lgsp_code_2', 'bdrorrm_code_2', 'customer_id_2', 'supervisor_code_2', 'mailto_2', 'mail_senton_2', 'mailsubject_2', 'sendto_2', 'senton_2', 'lccode_2', 'rapc_2', 'supervisor_name_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('pivotal_appid_3', 'application_number_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', 'master_policy_number_3', 'lg_code_3', 'lg_name_3', 'rm_code_3', 'sm_code_3', 'bdr_code_3', 'partner_fls_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'segment_3', 'subsegment_3', 'agent_code_3', '3', 'branchcode_3', 'sp_code_3', 'partner_code_3', 'sublgcode_3', 'business_segment_3', 'lgsp_code_3', 'bdrorrm_code_3', 'customer_id_3', 'supervisor_code_3', 'mailto_3', 'mail_senton_3', 'mailsubject_3', 'sendto_3', 'senton_3', 'lccode_3', 'rapc_3', 'supervisor_name_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Policy` (`Channel`, `AssignedToUser`, `G_CreatedUserRole`, `G_SourcingType`, `PolicyNumber`, `ClientCode`) VALUES
  ('Channel_1', 'AssignedToUser_1', '', 'G_SourcingType_1', '1', '1'),
  ('Channel_2', 'AssignedToUser_2', '', 'G_SourcingType_2', '2', '2'),
  ('Channel_3', 'AssignedToUser_3', 'zz_other_3', 'G_SourcingType_3', '3', '3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Referrer_Detail` (`Referrer_IdLG`, `Referrer_Id`, `Referrer_IdRM`, `ClientCode`, `Id`) VALUES
  ('Referrer_IdLG_1', 'Referrer_Id_1', 'Referrer_IdRM_1', '1', 'Id_1'),
  ('Referrer_IdLG_2', 'Referrer_Id_2', 'Referrer_IdRM_2', '2', 'Id_2'),
  ('Referrer_IdLG_3', 'Referrer_Id_3', 'Referrer_IdRM_3', '3', 'Id_3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Lead` (`TSEBDRCode`, `SubChannel`, `Channel`, `BankVerifierID`, `MaxAppNo`, `CreatedDate`) VALUES
  ('TSEBDRCode_1', 'SubChannel_1', 'Channel_1', 'BankVerifierID_1', '1', TIMESTAMP'2026-12-01 11:00:00'),
  ('TSEBDRCode_2', 'SubChannel_2', 'Channel_2', 'BankVerifierID_2', '2', TIMESTAMP'2026-12-01 12:00:00'),
  ('TSEBDRCode_3', 'SubChannel_3', 'Channel_3', 'BankVerifierID_3', '3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Policy` (`ApplicationNumber`, `PolicyNumber`, `CreatedBy`, `CreatedDate`) VALUES
  ('1', '1', 'CreatedBy_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '2', 'CreatedBy_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', '3', 'CreatedBy_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`parameter` (`parameter`, `name`, `key`, `lookup`) VALUES
  ('parameter_1', 'name_1', 'Bank Short Name', 'Cypher'),
  ('parameter_2', 'name_2', 'Bank Short Name', 'Cypher'),
  ('parameter_3', 'name_3', 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('internal_external_branchemployee_cypher_1', 'pid_1', 'root_pid_1', 'father_pid_1', 'internal_external_branchemployee_cypher', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
