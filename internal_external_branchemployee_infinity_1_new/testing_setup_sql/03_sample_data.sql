-- Sample setup for internal_external_branchemployee_infinity_1_new (jobs: internal_external_branchemployee_infinity_1_new), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

INSERT INTO `nivabupa_dev_ctp_catalog`.`nivabupa_ctp_raw`.`CTP_Records` (`Application_No`, `Policy_Number`, `Employee_Code`, `Branch_Code`, `CreatedOn`) VALUES
  ('0', 'Policy_Number_1', 'Employee_Code_1', 'Branch_Code_1', 'CreatedOn_1'),
  ('0', 'Policy_Number_2', 'Employee_Code_2', 'Branch_Code_2', 'CreatedOn_2'),
  ('zz_other_3', 'Policy_Number_3', 'Employee_Code_3', 'Branch_Code_3', 'CreatedOn_3');

INSERT INTO `nivabupa_dev_infinity_catalog`.`nivabupa_infinity_raw`.`infinity_app_merged_tbl` (`application_identifier`, `application_id`, `application_number`, `create_datetime_src`, `coinumber`, `is_renewal_signup`, `lg_code`, `lg_name`, `lc_code`, `sp_code`, `sp_name`, `rmcode`, `rm_name`, `dsacode`, `dstcode`, `dsaname`, `dstname`, `sourcing_remarksms`, `wmscodesme`, `wmscodesms`, `source_type`, `ipot_date`, `ipot_number`, `department_name`, `subdepartment_name`, `rm_department`, `partner_fls`, `master_policy_number`, `partner_id`, `e_branch_code`, `alpha`, `upd_datetime_src`, `replicationdatetime`, `partner_code`, `lgalpha`, `is_tele_sales_log`, `dsadstcode`, `branch_code`, `branch_name`, `mbhibranchid`, `parentapplicationnumber`, `dsadstname`, `thanosjourneyid`, `wms_code`, `creation_date_and_time`) VALUES
  ('application_identifier_1', 'application_id_1', 'application_number_1', TIMESTAMP'2026-12-01 11:00:00', '', FALSE, 'lg_code_1', 'lg_name_1', 'lc_code_1', 'sp_code_1', 'sp_name_1', 'rmcode_1', 'rm_name_1', 'dsacode_1', 'dstcode_1', 'dsaname_1', 'dstname_1', 'sourcing_remarksms_1', 'wmscodesme_1', 'wmscodesms_1', 'source_type_1', TIMESTAMP'2026-12-01 11:00:00', 'ipot_number_1', 'department_name_1', 'subdepartment_name_1', 'rm_department_1', 'partner_fls_1', 'master_policy_number_1', 'partner_id_1', '1', 'alpha_1', TIMESTAMP'2026-12-01 11:00:00', TIMESTAMP'2026-12-01 11:00:00', 'CORPORATESALARY', 'lgalpha_1', 'TRUE', 'dsadstcode_1', 'branch_code_1', 'branch_name_1', 'mbhibranchid_1', 'parentapplicationnumber_1', 'dsadstname_1', 'thanosjourneyid_1', 'wms_code_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('application_identifier_2', 'application_id_2', 'application_number_2', TIMESTAMP'2026-12-01 12:00:00', '', TRUE, 'lg_code_2', 'lg_name_2', 'lc_code_2', 'sp_code_2', 'sp_name_2', 'rmcode_2', 'rm_name_2', 'dsacode_2', 'dstcode_2', 'dsaname_2', 'dstname_2', 'sourcing_remarksms_2', 'wmscodesme_2', 'wmscodesms_2', 'source_type_2', TIMESTAMP'2026-12-01 12:00:00', 'ipot_number_2', 'department_name_2', 'subdepartment_name_2', 'rm_department_2', 'partner_fls_2', 'master_policy_number_2', 'partner_id_2', '2', 'alpha_2', TIMESTAMP'2026-12-01 12:00:00', TIMESTAMP'2026-12-01 12:00:00', 'LMS', 'lgalpha_2', 'TRUE', 'dsadstcode_2', 'branch_code_2', 'branch_name_2', 'mbhibranchid_2', 'parentapplicationnumber_2', 'dsadstname_2', 'thanosjourneyid_2', 'wms_code_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('application_identifier_3', 'application_id_3', 'application_number_3', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', FALSE, 'lg_code_3', 'lg_name_3', 'lc_code_3', 'sp_code_3', 'sp_name_3', 'rmcode_3', 'rm_name_3', 'dsacode_3', 'dstcode_3', 'dsaname_3', 'dstname_3', 'sourcing_remarksms_3', 'wmscodesme_3', 'wmscodesms_3', 'source_type_3', TIMESTAMP'2026-12-01 13:00:00', 'ipot_number_3', 'department_name_3', 'subdepartment_name_3', 'rm_department_3', 'partner_fls_3', 'master_policy_number_3', 'partner_id_3', '3', 'alpha_3', TIMESTAMP'2026-12-01 13:00:00', TIMESTAMP'2026-12-01 13:00:00', 'zz_other_3', 'lgalpha_3', 'zz_other_3', 'dsadstcode_3', 'branch_code_3', 'branch_name_3', 'mbhibranchid_3', 'parentapplicationnumber_3', 'dsadstname_3', 'thanosjourneyid_3', 'wms_code_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Policy` (`Channel`, `AssignedToUser`, `G_CreatedUserRole`, `G_SourcingType`, `PolicyNumber`, `ClientCode`) VALUES
  ('Channel_1', '', '', 'G_SourcingType_1', '1', '1'),
  ('Channel_2', '', '', 'G_SourcingType_2', '2', '2'),
  ('Channel_3', 'zz_other_3', 'zz_other_3', 'G_SourcingType_3', '3', '3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`BANCA_COM_Client_Referrer_Detail` (`Referrer_IdLG`, `Referrer_Id`, `Referrer_IdRM`, `ClientCode`, `Id`) VALUES
  ('Referrer_IdLG_1', 'Referrer_Id_1', 'Referrer_IdRM_1', '1', 'Id_1'),
  ('Referrer_IdLG_2', 'Referrer_Id_2', 'Referrer_IdRM_2', '2', 'Id_2'),
  ('Referrer_IdLG_3', 'Referrer_Id_3', 'Referrer_IdRM_3', '3', 'Id_3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Lead` (`TSEBDRCode`, `SubChannel`, `Channel`, `BankVerifierID`, `MaxAppNo`, `CreatedDate`, `MaxAppNo1`) VALUES
  ('', '', 'Channel_1', '', '1', TIMESTAMP'2026-12-01 11:00:00', '1'),
  ('', '', 'Channel_2', '', '2', TIMESTAMP'2026-12-01 12:00:00', '2'),
  ('zz_other_3', 'zz_other_3', 'Channel_3', 'zz_other_3', '3', TIMESTAMP'2026-12-01 13:00:00', '3');

INSERT INTO `nivabupa_dev_otc_catalog`.`nivabupa_otc_raw`.`HDFC_COM_Client_Policy` (`ApplicationNumber`, `PolicyNumber`, `CreatedBy`, `CreatedDate`) VALUES
  ('1', '1', 'CreatedBy_1', TIMESTAMP'2026-12-01 11:00:00'),
  ('2', '2', 'CreatedBy_2', TIMESTAMP'2026-12-01 12:00:00'),
  ('3', '3', 'CreatedBy_3', TIMESTAMP'2026-12-01 13:00:00');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`parameter` (`parameter`, `name`, `key`, `lookup`) VALUES
  ('parameter_1', 'name_1', 'Bank Short Name', 'Agent Code'),
  ('parameter_2', 'name_2', 'Bank Short Name', 'Agent Code'),
  ('parameter_3', 'name_3', 'zz_other_3', 'zz_other_3');

INSERT INTO `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`partner_master` (`customer_id`, `agent_code`) VALUES
  ('customer_id_1', 'agent_code_1'),
  ('customer_id_2', 'agent_code_2'),
  ('customer_id_3', 'agent_code_3');

INSERT INTO `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (`job_name`, `pid`, `root_pid`, `father_pid`, `table_name`, `status`, `created_date`, `modified_date`, `last_load_date`) VALUES
  ('internal_external_branchemployee_infinity_1_new', 'pid_1', 'root_pid_1', 'father_pid_1', 'internal_external_branchemployee_infinity', 'success', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00', TIMESTAMP'2020-01-01 00:00:00');
