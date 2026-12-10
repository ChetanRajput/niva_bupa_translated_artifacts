-- Sample setup for PROVIDER_MASTER_MAXIMUS (jobs: PROVIDER_MASTER_MAXIMUS), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

-- MAXIMUS.DC_CITY in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`DC_CITY` (
  `EDESC` string,
  `CITY_CODE` string
) USING DELTA;

-- MAXIMUS.PV_NETWORK_SET in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`PV_NETWORK_SET` (
  `NET_SET_ID` string
) USING DELTA;

-- MAXIMUS.PV_NET_SET_PROV in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`PV_NET_SET_PROV` (
  `PROV_CODE` string,
  `CRT_DATE` timestamp,
  `NET_SET_ID` string
) USING DELTA;

-- MAXIMUS.PV_PROVIDER in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`PV_PROVIDER` (
  `CITY_CODE` string,
  `CONTACT_PERSON_NAME` string,
  `CONTACT_PERSON_NUMBER` string,
  `CREDIT_PERIOD` string,
  `CTRY_CODE` string,
  `DATE_OF_NOTICE` timestamp,
  `DEACTIVE` string,
  `EFF_FROM` timestamp,
  `EFF_DATE` timestamp,
  `HOSPITAL_GRADE` string,
  `HOSPITAL_SCORE` string,
  `NOOFBEDS` string,
  `PROV_NAME` string,
  `PROV_CODE` string,
  `REPLICATIONDATETIME` timestamp,
  `ROHINIID` string,
  `STATE` string,
  `TERM_DATE` timestamp,
  `TERMINATION_REASON` string,
  `PAN_NO` string,
  `REG_NO` string,
  `UPD_DATE` timestamp,
  `PIN_CODE` string,
  `TYPE_STATUS` string
) USING DELTA;

-- MAXIMUS.SY_SYS_CODE in Postgres; read by the job
CREATE TABLE IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`.`SY_SYS_CODE` (
  `EDESC` string,
  `SYS_CODE` string,
  `SYS_TYPE` string
) USING DELTA;

-- cur_mdm_master.provider_master in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_mdm_master_catalog`.`nivabupa_mdm_master_curated`.`provider_master` (
  `city_code` string,
  `city_name` string,
  `contact_person_name` string,
  `contact_person_number` string,
  `credit_period` string,
  `country_code` string,
  `country_name` string,
  `date_of_notice` timestamp,
  `deactive_flag` string,
  `effective_from` timestamp,
  `effective_date` timestamp,
  `hospital_grade` string,
  `hospital_score` string,
  `no_of_beds` string,
  `provider_name` string,
  `provider_code` string,
  `replicationdatetime` timestamp,
  `rohini_id` string,
  `state_code` string,
  `termination_date` timestamp,
  `termination_reason` string,
  `creation_date_and_time` timestamp,
  `last_updated_date_and_time` timestamp,
  `deletion_status` string,
  `pan_no` string,
  `network_status` string,
  `registration_number` string,
  `state_name` string,
  `upd_datetime_src` timestamp,
  `pin_code` string,
  `type_status` string
) USING DELTA;

-- log_db.control_prod in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`control_prod` (
  `job_name` string,
  `table_name` string,
  `status` string,
  `created_date` timestamp,
  `modified_date` timestamp,
  `root_pid` string,
  `pid` string,
  `father_pid` string,
  `last_load_date` timestamp
) USING DELTA;

-- log_db.error_logs in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`error_logs` (
  `moment` timestamp,
  `pid` string,
  `root_pid` string,
  `father_pid` string,
  `project` string,
  `job` string,
  `context` string,
  `priority` int,
  `type` string,
  `origin` string,
  `message` string,
  `code` int
) USING DELTA;

-- log_db.ods_data_load_status_prod in Postgres; written by the job (starts empty unless seeded)
CREATE TABLE IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`.`ods_data_load_status_prod` (
  `pid` string,
  `root_pid` string,
  `father_pid` string,
  `sourcesystem` string,
  `tablename` string,
  `status` string,
  `enddate` timestamp,
  `job_name` string,
  `record_count` int,
  `record_count_updated` int,
  `startdate` timestamp
) USING DELTA;
