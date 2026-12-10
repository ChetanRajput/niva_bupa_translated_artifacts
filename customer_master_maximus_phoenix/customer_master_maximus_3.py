# Databricks notebook source
# Translated from Talend job customer_master_maximus_3 0.5 (customer_master_maximus_phoenix/process/customer_master_maximus_3_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'customer_master_maximus_3'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_system2': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbport': 'String',
 'targetdbserver': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'toemail': 'String',
 'last_load_date': 'String',
 'max_rejection_id': 'Integer',
 'rejected_count': 'Integer',
 'rejection_reason': 'String',
 'last_load_date2': 'String',
 'hist_table_name': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'delta_table_name': 'String',
 'incremental_end_datetime': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '1/1/1900 0:00',
 'source_system': 'maximus',
 'source_system2': 'phoenix',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'PHOENIX',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'customer_master',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'last_load_date': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': None,
 'last_load_date2': None,
 'hist_table_name': 'customer_master_hist',
 'config_file_path': '"/home/nivanewbi/context_customer_master_preprod.csv"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'delta_table_name': 'customer_master_maximus_delta',
 'incremental_end_datetime': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_1()  # COMPONENT_OK tPrejob_1 -> tJava_1

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = True
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_3_NB_LINE_INSERTED'] = int('0')
    globalMap['recordCount'] = int('0')
    context.source_table_name = 'MR_CUSTOMER_TBL'
    context.target_table_name = 'customer_master'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_4()  # SUBJOB_OK tJava_1 -> tJava_4

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # COMPONENT_ERROR tDBConnection_1 -> tJava_2
        raise
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (log_db)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tDie_3()  # COMPONENT_ERROR tDBConnection_3 -> tDie_3
        raise

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_1()  # COMPONENT_OK tSendMail_1 -> tDie_1

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_2()  # COMPONENT_OK tSendMail_2 -> tDie_2

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1 (DBClose_postgres_stg)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_4 -> tDBInput_2
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_9 -> tSetGlobalVar_2

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (MR_CUSTOMER_TBL)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row4 = by_position(read_sql(f"""
/* SELECT * FROM ( */
SELECT
  b.`TITLE` AS title_s160,
  CONCAT(
    COALESCE(b.`FIRST_NAME`, ''),
    ' ',
    COALESCE(b.`MIDDLE_NAME`, ''),
    ' ',
    COALESCE(b.`LAST_NAME`, '')
  ) AS name_s161,
  b.`FIRST_NAME` AS first_name_s161,
  b.`MIDDLE_NAME` AS middle_name_s161,
  b.`LAST_NAME` AS last_name_s161,
  b.`CUST_DOB` AS dob_s163,
  b.`CUST_GENDER` AS gender_s164,
  NULL AS height_s165,
  NULL AS weight_s166,
  c.`EDESC` AS nationality_s167,
  b.`PHONE_NO3` AS mobile_number_s176,
  b.`CUST_EMAIL` AS email_id_s177,
  NULL AS certificate_number,
  b.`PHONE_NO1` AS alternate_number1,
  NULL AS annual_income,
  NULL AS occupation,
  b.`MARITAL_STATUS` AS marital_status,
  NULL AS education_details,
  b.`PEP_LIFEINSURED` AS pep,
  b.`PHONE_NO2` AS alternate_number2,
  'NA' AS membership_id_s015,
  'NA' AS member_no_s016,
  b.`PIVOTAL_ID` AS customer_id_s013,
  b.`PROP_NOT_INS` AS is_proposer,
  'N' AS is_proposer_insured,
  b.`CONT_NO` AS cont_no,
  b.`CRT_DATE`,
  b.`UPD_DATE`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL AS b
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS c
  ON b.`NATIONALITY` = c.`SYS_CODE` AND c.`SYS_TYPE` = 'NATIONALITY'
WHERE
  b.`CONT_NO` LIKE '3%'
  AND b.`PROP_NOT_INS` = 'N'
  AND (
    b.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR b.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR b.`CRT_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['title_s160', 'name_s161', 'first_name_s161', 'middle_name_s161', 'last_name_s161', 'dob_s163', 'gender_s164', 'height_s165', 'weight_s166', 'nationality_s167', 'mobile_number_s176', 'email_id_s177', 'certificate_number', 'alternate_number1', 'annual_income', 'occupation', 'maritual_status', 'education_details', 'pep', 'alternate_number2', 'membership_id_s015', 'member_no_s016', 'customer_id_s013', 'is_proposer', 'is_proposer_insured', 'cont_no', 'CRT_DATE', 'UPD_DATE'])
    df_row4 = talend_schema(df_row4, [('title_s160', 'String'), ('name_s161', 'String'), ('first_name_s161', 'String'), ('middle_name_s161', 'String'), ('last_name_s161', 'String'), ('dob_s163', 'Date'), ('gender_s164', 'String'), ('height_s165', 'BigDecimal'), ('weight_s166', 'BigDecimal'), ('nationality_s167', 'String'), ('mobile_number_s176', 'String'), ('email_id_s177', 'String'), ('certificate_number', 'String'), ('alternate_number1', 'String'), ('annual_income', 'BigDecimal'), ('occupation', 'String'), ('maritual_status', 'String'), ('education_details', 'String'), ('pep', 'String'), ('alternate_number2', 'String'), ('membership_id_s015', 'String'), ('member_no_s016', 'String'), ('customer_id_s013', 'String'), ('is_proposer', 'String'), ('is_proposer_insured', 'String'), ('cont_no', 'String'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date')])
    # --- tMap tMap_5 (segregating_input)
    _m = df_row4.alias('row4')
    _m = _m.withColumn("__var_email_flg", F.when(ISNULL(F.col("row4.email_id_s177")), F.lit(True)).otherwise(isEmailValid(F.col("row4.email_id_s177"))))
    _m = _m.withColumn("__var_mobile_flg", F.when(ISNULL(F.col("row4.mobile_number_s176")), F.lit(True)).otherwise(isMobilevalid(F.col("row4.mobile_number_s176"))))
    _m = _m.withColumn("__var_title_flg", F.when(ISNULL(F.col("row4.title_s160")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_name_flg", F.when(ISNULL(F.col("row4.name_s161")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_first_name_flg", F.when(ISNULL(F.col("row4.first_name_s161")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_middle_name_flg", F.when(ISNULL(F.col("row4.middle_name_s161")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_last_name_flg", F.when(ISNULL(F.col("row4.last_name_s161")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_dob_flg", F.when(ISNULL(F.col("row4.dob_s163")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_nationality_flg", F.when(ISNULL(F.col("row4.nationality_s167")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_membership_flg", F.when(ISNULL(F.col("row4.membership_id_s015")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_dob_date_flg", F.when(ISNULL(F.col("row4.dob_s163")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_member_no_flg", F.when(ISNULL(F.col("row4.member_no_s016")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_customer_flg", F.when(ISNULL(F.col("row4.customer_id_s013")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_email_msg", F.when((F.col("__var_email_flg") == F.lit(False)), F.lit('email_id_s177')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_mobile_msg", F.when((F.col("__var_mobile_flg") == F.lit(False)), F.lit('mobile_number_s176')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_title_msg", F.when((F.col("__var_title_flg") == F.lit(False)), F.lit('title_s160')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_name_msg", F.when((F.col("__var_name_flg") == F.lit(False)), F.lit('name_s161')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_first_name_msg", F.when((F.col("__var_first_name_flg") == F.lit(False)), F.lit('first_name_s161')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_middle_name_msg", F.when((F.col("__var_middle_name_flg") == F.lit(False)), F.lit('middle_name_s161')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_last_name_msg", F.when((F.col("__var_last_name_flg") == F.lit(False)), F.lit('last_name_s161')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_dob_msg", F.when((F.col("__var_dob_flg") == F.lit(False)), F.lit('dob_s163')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_nationality_msg", F.when((F.col("__var_nationality_flg") == F.lit(False)), F.lit('nationality_s167')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_membership_msg", F.when((F.col("__var_membership_flg") == F.lit(False)), F.lit('membership_id_s015')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_member_no_msg", F.when((F.col("__var_member_no_flg") == F.lit(False)), F.lit('member_no_s016')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_customer_msg", F.when((F.col("__var_customer_flg") == F.lit(False)), F.lit('customer_id_s013')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_dob_date_msg", F.when((F.col("__var_dob_date_flg") == F.lit(False)), F.lit('dob_s163')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((((((((((F.col("__var_mobile_flg") == F.lit(True)) & (F.col("__var_title_flg") == F.lit(True))) & (F.col("__var_name_flg") == F.lit(True))) & (F.col("__var_first_name_flg") == F.lit(True))) & (F.col("__var_name_flg") == F.lit(True))) & (F.col("__var_middle_name_flg") == F.lit(True))) & (F.col("__var_last_name_flg") == F.lit(True))) & (F.col("__var_dob_flg") == F.lit(True))) & (F.col("__var_nationality_flg") == F.lit(True))) & (F.col("__var_membership_flg") == F.lit(True))) & (F.col("__var_member_no_flg") == F.lit(True))) & (F.col("__var_customer_flg") == F.lit(True))) & (F.col("__var_email_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_mobile_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_mobile_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_email_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_email_msg"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_title_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_title_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_first_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_first_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_middle_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_middle_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_last_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_last_name_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_dob_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_nationality_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_nationality_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_membership_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_membership_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_member_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_member_no_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_customer_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_customer_msg"), F.lit(' is null')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & F.col("__var_rejection_reason").contains(F.lit('invalid format'))), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_mobile_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_mobile_msg"), F.lit(' ; '))), F.when((F.col("__var_email_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_email_msg"), F.lit(' ; ')))), F.when((F.col("__var_title_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_title_msg"), F.lit(' ; ')))), F.when((F.col("__var_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_name_msg"), F.lit(' ; ')))), F.when((F.col("__var_first_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_first_name_msg"), F.lit(' ; ')))), F.when((F.col("__var_middle_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_middle_name_msg"), F.lit(' ; ')))), F.when((F.col("__var_last_name_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_last_name_msg"), F.lit(' ; ')))), F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_dob_msg"), F.lit(' ; ')))), F.when((F.col("__var_nationality_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_nationality_msg"), F.lit(' ; ')))), F.when((F.col("__var_membership_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_membership_msg"), F.lit(' ; ')))), F.when((F.col("__var_member_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_member_no_msg"), F.lit(' ; ')))), F.when((F.col("__var_customer_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_customer_msg"))))
    _m = _m.withColumn("__var_rejection_id", F.lit(0))
    df_copyOfrow1 = _m.select(
    F.col("row4.title_s160").alias('title_s160'),
    F.col("row4.name_s161").alias('name_s161'),
    F.col("row4.first_name_s161").alias('first_name_s161'),
    F.col("row4.middle_name_s161").alias('middle_name_s161'),
    F.col("row4.last_name_s161").alias('last_name_s161'),
    F.col("row4.dob_s163").alias('dob_s163'),
    F.col("row4.gender_s164").alias('gender_s164'),
    F.col("row4.height_s165").alias('height_s165'),
    F.col("row4.weight_s166").alias('weight_s166'),
    F.col("row4.nationality_s167").alias('nationality_s167'),
    F.when((((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False))) == F.lit(True)), F.lit('')).otherwise(F.col("row4.mobile_number_s176")).alias('mobile_number_s176'),
    F.when((((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False))) == F.lit(True)), F.lit('')).otherwise(F.col("row4.email_id_s177")).alias('email_id_s177'),
    F.col("row4.membership_id_s015").alias('membership_id_s015'),
    F.col("row4.member_no_s016").alias('member_no_s016'),
    F.col("row4.customer_id_s013").alias('customer_id_s013'),
    F.col("row4.is_proposer").alias('is_proposer'),
    F.col("row4.is_proposer_insured").alias('is_proposer_insured'),
    F.col("row4.certificate_number").alias('certificate_number'),
    F.col("row4.alternate_number1").alias('alternate_number1'),
    F.col("row4.annual_income").alias('annual_income'),
    F.col("row4.occupation").alias('occupation'),
    F.col("row4.maritual_status").alias('maritual_status'),
    F.col("row4.education_details").alias('education_details'),
    F.col("row4.pep").alias('pep'),
    F.col("row4.alternate_number2").alias('alternate_number2'),
    F.col("row4.cont_no").alias('cont_no'),
    F.col("row4.CRT_DATE").alias('CRT_DATE'),
    F.col("row4.UPD_DATE").alias('UPD_DATE')
)
    # output copyOfinvalid_rejected_flow is not connected
    # output copyOfmadatory_rejected_flow is not connected
    # --- tMap tMap_6
    _m = df_copyOfrow1.alias('copyOfrow1')
    df_copyOfout1 = _m.select(
    F.lit(None).alias('entity_id'),
    F.col("copyOfrow1.title_s160").alias('title'),
    F.col("copyOfrow1.name_s161").alias('name'),
    F.col("copyOfrow1.first_name_s161").alias('first_name'),
    F.col("copyOfrow1.middle_name_s161").alias('middle_name'),
    F.col("copyOfrow1.last_name_s161").alias('last_name'),
    F.col("copyOfrow1.dob_s163").alias('dob'),
    F.lit(None).alias('age'),
    F.col("copyOfrow1.gender_s164").alias('gender'),
    F.col("copyOfrow1.height_s165").alias('height'),
    F.col("copyOfrow1.weight_s166").alias('weight'),
    F.col("copyOfrow1.nationality_s167").alias('nationality'),
    F.lit(None).alias('landlinenumber'),
    F.col("copyOfrow1.mobile_number_s176").alias('mobile_number'),
    F.col("copyOfrow1.email_id_s177").alias('email_id'),
    F.col("copyOfrow1.certificate_number").alias('certificate_number'),
    F.col("copyOfrow1.alternate_number1").alias('alternate_number1'),
    F.col("copyOfrow1.annual_income").alias('annual_income'),
    F.col("copyOfrow1.occupation").alias('occupation'),
    F.col("copyOfrow1.maritual_status").alias('marital_status'),
    F.col("copyOfrow1.education_details").alias('education_details'),
    F.lit(None).alias('citizenship'),
    F.col("copyOfrow1.pep").alias('pep'),
    F.col("copyOfrow1.alternate_number2").alias('alternate_number2'),
    F.col("copyOfrow1.membership_id_s015").alias('membership_id'),
    F.col("copyOfrow1.member_no_s016").alias('member_no'),
    F.col("copyOfrow1.customer_id_s013").alias('customer_id'),
    F.col("copyOfrow1.is_proposer").alias('is_proposer'),
    F.col("copyOfrow1.is_proposer_insured").alias('is_proposer_insured'),
    F.lit('no').alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    F.col("copyOfrow1.cont_no").alias('cont_no'),
    F.lit('NA').alias('application_form_id'),
    F.lit('NA').alias('partner_fls_name'),
    F.col("copyOfrow1.CRT_DATE").alias('create_date'),
    F.col("copyOfrow1.UPD_DATE").alias('upd_date')
)
    # --- tPostgresqlOutput tDBOutput_5 (customer_master_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_copyOfout1.select(F.col("entity_id").alias("entity_id"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("gender").alias("gender"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("nationality").alias("nationality"), F.col("landlinenumber").alias("landlinenumber"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("certificate_number").alias("certificate_number"), F.col("alternate_number1").alias("alternate_number1"), F.col("annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("marital_status").alias("marital_status"), F.col("education_details").alias("education_details"), F.col("citizenship").alias("citizenship"), F.col("pep").alias("pep"), F.col("alternate_number2").alias("alternate_number2"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("is_proposer").alias("is_proposer"), F.col("is_proposer_insured").alias("is_proposer_insured"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("cont_no").alias("cont_no"), F.col("application_form_id").alias("application_form_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date")), _t, 'INSERT', keys=['member_no', 'cont_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBInput_5()  # SUBJOB_OK tDBInput_4 -> tDBInput_5

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_1 (customer_master)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row1 = by_position(read_sql(f"""
SELECT
  entity_id,
  title,
  name,
  first_name,
  middle_name,
  last_name,
  dob,
  age,
  gender,
  height,
  weight,
  nationality,
  landlinenumber,
  mobile_number,
  email_id,
  certificate_number,
  alternate_number1,
  annual_income,
  occupation,
  marital_status,
  education_details,
  citizenship,
  pep,
  alternate_number2,
  membership_id,
  member_no,
  customer_id,
  is_proposer,
  is_proposer_insured,
  deletion_status,
  source_application,
  creation_date_and_time,
  last_updated_date_and_time,
  cont_no,
  payer_relationship_with_proposer,
  application_form_id,
  application_id,
  partner_fls_name,
  create_date,
  upd_date,
  relationship_with_proposer,
  create_datetime_src,
  upd_datetime_src,
  replicationdatetime,
  application_no
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.customer_master
WHERE
  `source_application` = 'maximus'
  AND `member_no` IN (
    SELECT
      `member_no`
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  )
  AND `cont_no` IN (
    SELECT
      `cont_no`
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  )
"""), ['entity_id', 'title', 'name', 'first_name', 'middle_name', 'last_name', 'dob', 'age', 'gender', 'height', 'weight', 'nationality', 'landlinenumber', 'mobile_number', 'email_id', 'certificate_number', 'alternate_number1', 'annual_income', 'occupation', 'marital_status', 'education_details', 'citizenship', 'pep', 'alternate_number2', 'membership_id', 'member_no', 'customer_id', 'is_proposer', 'is_proposer_insured', 'deletion_status', 'source_application', 'creation_date_and_time', 'last_updated_date_and_time', 'cont_no', 'payer_relationship_with_proposer', 'application_form_id', 'application_id', 'partner_fls_name', 'create_date', 'upd_date', 'relationship_with_proposer', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'application_no'])
    df_row1 = talend_schema(df_row1, [('entity_id', 'String'), ('title', 'String'), ('name', 'String'), ('first_name', 'String'), ('middle_name', 'String'), ('last_name', 'String'), ('dob', 'Date'), ('age', 'Integer'), ('gender', 'String'), ('height', 'BigDecimal'), ('weight', 'BigDecimal'), ('nationality', 'String'), ('landlinenumber', 'String'), ('mobile_number', 'String'), ('email_id', 'String'), ('certificate_number', 'String'), ('alternate_number1', 'String'), ('annual_income', 'BigDecimal'), ('occupation', 'String'), ('marital_status', 'String'), ('education_details', 'String'), ('citizenship', 'String'), ('pep', 'String'), ('alternate_number2', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('customer_id', 'String'), ('is_proposer', 'String'), ('is_proposer_insured', 'String'), ('deletion_status', 'String'), ('source_application', 'String'), ('creation_date_and_time', 'Date'), ('last_updated_date_and_time', 'Date'), ('cont_no', 'String'), ('payer_relationship_with_proposer', 'String'), ('application_form_id', 'String'), ('application_id', 'String'), ('partner_fls_name', 'String'), ('create_date', 'Date'), ('upd_date', 'Date'), ('relationship_with_proposer', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('application_no', 'String')])
    # --- tPostgresqlInput tDBInput_5 (customer_master_delta)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row3 = by_position(read_sql(f"""
/* SELECT * from \"cur_preprod_mdm_master\".\"customer_master_delta\" */
SELECT
  `entity_id`,
  `title`,
  `name`,
  `first_name`,
  `middle_name`,
  `last_name`,
  `dob`,
  `age`,
  `gender`,
  `height`,
  `weight`,
  `nationality`,
  `landlinenumber`,
  `mobile_number`,
  `email_id`,
  `certificate_number`,
  `alternate_number1`,
  `annual_income`,
  `occupation`,
  `marital_status`,
  `education_details`,
  `citizenship`,
  `pep`,
  `alternate_number2`,
  `membership_id`,
  `member_no`,
  `customer_id`,
  `is_proposer`,
  `is_proposer_insured`,
  `deletion_status`,
  `source_application`,
  `cont_no`,
  `application_form_id`,
  `partner_fls_name`,
  `create_date`,
  `upd_date`
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
"""), ['entity_id', 'title', 'name', 'first_name', 'middle_name', 'last_name', 'dob', 'age', 'gender', 'height', 'weight', 'nationality', 'landlinenumber', 'mobile_number', 'email_id', 'certificate_number', 'alternate_number1', 'annual_income', 'occupation', 'marital_status', 'education_details', 'citizenship', 'pep', 'alternate_number2', 'membership_id', 'member_no', 'customer_id', 'is_proposer', 'is_proposer_insured', 'deletion_status', 'source_application', 'cont_no', 'application_form_id', 'partner_fls_name', 'create_date', 'upd_date'])
    df_row3 = talend_schema(df_row3, [('entity_id', 'String'), ('title', 'String'), ('name', 'String'), ('first_name', 'String'), ('middle_name', 'String'), ('last_name', 'String'), ('dob', 'Date'), ('age', 'Integer'), ('gender', 'String'), ('height', 'BigDecimal'), ('weight', 'BigDecimal'), ('nationality', 'String'), ('landlinenumber', 'String'), ('mobile_number', 'String'), ('email_id', 'String'), ('certificate_number', 'String'), ('alternate_number1', 'String'), ('annual_income', 'BigDecimal'), ('occupation', 'String'), ('marital_status', 'String'), ('education_details', 'String'), ('citizenship', 'String'), ('pep', 'String'), ('alternate_number2', 'String'), ('membership_id', 'String'), ('member_no', 'String'), ('customer_id', 'String'), ('is_proposer', 'String'), ('is_proposer_insured', 'String'), ('deletion_status', 'String'), ('source_application', 'String'), ('cont_no', 'String'), ('application_form_id', 'String'), ('partner_fls_name', 'String'), ('create_date', 'Date'), ('upd_date', 'Date')])
    # --- tMap tMap_9
    _m = df_row3.alias('row3')
    _lk = df_row1.alias('row1')
    _lk = dedupe_lookup(_lk, ['member_no', 'cont_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row3.member_no")).eqNullSafe(F.col("row1.member_no")) & (F.col("row3.cont_no")).eqNullSafe(F.col("row1.cont_no")), 'left')
    df_update_ = _m.select(
    F.col("row3.entity_id").alias('entity_id'),
    F.col("row3.title").alias('title'),
    F.col("row3.name").alias('name'),
    F.col("row3.first_name").alias('first_name'),
    F.col("row3.middle_name").alias('middle_name'),
    F.col("row3.last_name").alias('last_name'),
    F.col("row3.dob").alias('dob'),
    F.col("row3.age").alias('age'),
    F.col("row3.gender").alias('gender'),
    F.col("row3.height").alias('height'),
    F.col("row3.weight").alias('weight'),
    F.col("row3.nationality").alias('nationality'),
    F.col("row3.landlinenumber").alias('landlinenumber'),
    F.col("row3.mobile_number").alias('mobile_number'),
    F.col("row3.email_id").alias('email_id'),
    F.col("row3.certificate_number").alias('certificate_number'),
    F.col("row3.alternate_number1").alias('alternate_number1'),
    F.col("row3.annual_income").alias('annual_income'),
    F.col("row3.occupation").alias('occupation'),
    F.col("row3.marital_status").alias('marital_status'),
    F.col("row3.education_details").alias('education_details'),
    F.col("row3.citizenship").alias('citizenship'),
    F.col("row3.pep").alias('pep'),
    F.col("row3.alternate_number2").alias('alternate_number2'),
    F.col("row3.membership_id").alias('membership_id'),
    F.lit('NA').alias('member_no'),
    F.col("row3.customer_id").alias('customer_id'),
    F.col("row3.is_proposer").alias('is_proposer'),
    F.col("row3.is_proposer_insured").alias('is_proposer_insured'),
    F.col("row3.deletion_status").alias('deletion_status'),
    F.col("row3.source_application").alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row3.cont_no").alias('cont_no'),
    F.col("row3.application_form_id").alias('application_form_id'),
    F.col("row3.partner_fls_name").alias('partner_fls_name'),
    F.col("row3.create_date").alias('create_datetime_src'),
    F.col("row3.upd_date").alias('upd_datetime_src')
)
    df_hist_ = _m.filter((F.col("row1.member_no").isNotNull() & F.col("row1.cont_no").isNotNull())).select(
    F.col("row1.entity_id").alias('entity_id'),
    F.col("row1.title").alias('title'),
    F.col("row1.name").alias('name'),
    F.col("row1.first_name").alias('first_name'),
    F.col("row1.middle_name").alias('middle_name'),
    F.col("row1.last_name").alias('last_name'),
    F.col("row1.dob").alias('dob'),
    F.col("row1.age").alias('age'),
    F.col("row1.gender").alias('gender'),
    F.col("row1.height").alias('height'),
    F.col("row1.weight").alias('weight'),
    F.col("row1.nationality").alias('nationality'),
    F.col("row1.landlinenumber").alias('landlinenumber'),
    F.col("row1.mobile_number").alias('mobile_number'),
    F.col("row1.email_id").alias('email_id'),
    F.col("row1.certificate_number").alias('certificate_number'),
    F.col("row1.alternate_number1").alias('alternate_number1'),
    F.col("row1.annual_income").alias('annual_income'),
    F.col("row1.occupation").alias('occupation'),
    F.col("row1.marital_status").alias('marital_status'),
    F.col("row1.education_details").alias('education_details'),
    F.col("row1.citizenship").alias('citizenship'),
    F.col("row1.pep").alias('pep'),
    F.col("row1.alternate_number2").alias('alternate_number2'),
    F.col("row1.membership_id").alias('membership_id'),
    F.lit('NA').alias('member_no'),
    F.col("row1.customer_id").alias('customer_id'),
    F.col("row1.is_proposer").alias('is_proposer'),
    F.col("row1.is_proposer_insured").alias('is_proposer_insured'),
    F.col("row1.deletion_status").alias('deletion_status'),
    F.col("row1.source_application").alias('source_application'),
    F.col("row1.creation_date_and_time").alias('creation_date_and_time'),
    F.col("row1.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("row1.cont_no").alias('cont_no'),
    F.col("row1.payer_relationship_with_proposer").alias('payer_relationship_with_proposer'),
    F.col("row1.application_form_id").alias('application_form_id'),
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.partner_fls_name").alias('partner_fls_name'),
    F.col("row1.create_date").alias('create_date'),
    F.col("row1.upd_date").alias('upd_date'),
    F.col("row1.relationship_with_proposer").alias('relationship_with_proposer'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row1.application_no").alias('application_no'),
    getCurrentDate().alias('hist_load_date')
)
    # --- tPostgresqlOutput tDBOutput_2 (customer_master_hist)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.hist_table_name}"
    _res = write_delta(df_hist_.select(F.col("entity_id").alias("entity_id"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("gender").alias("gender"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("nationality").alias("nationality"), F.col("landlinenumber").alias("landlinenumber"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("certificate_number").alias("certificate_number"), F.col("alternate_number1").alias("alternate_number1"), F.col("annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("marital_status").alias("marital_status"), F.col("education_details").alias("education_details"), F.col("citizenship").alias("citizenship"), F.col("pep").alias("pep"), F.col("alternate_number2").alias("alternate_number2"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("is_proposer").alias("is_proposer"), F.col("is_proposer_insured").alias("is_proposer_insured"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("cont_no").alias("cont_no"), F.col("payer_relationship_with_proposer").alias("payer_relationship_with_proposer"), F.col("application_form_id").alias("application_form_id"), F.col("application_id").alias("application_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("application_no").alias("application_no"), F.col("hist_load_date").alias("hist_load_date")), _t, 'INSERT', keys=['member_no', 'cont_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8 (customer_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_update_.select(F.col("entity_id").alias("entity_id"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("gender").alias("gender"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("nationality").alias("nationality"), F.col("landlinenumber").alias("landlinenumber"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("certificate_number").alias("certificate_number"), F.col("alternate_number1").alias("alternate_number1"), F.col("annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("marital_status").alias("marital_status"), F.col("education_details").alias("education_details"), F.col("citizenship").alias("citizenship"), F.col("pep").alias("pep"), F.col("alternate_number2").alias("alternate_number2"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("is_proposer").alias("is_proposer"), F.col("is_proposer_insured").alias("is_proposer_insured"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("cont_no").alias("cont_no"), F.col("application_form_id").alias("application_form_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src")), _t, 'UPDATE', keys=['member_no', 'cont_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1
    sj_tJava_8()  # SUBJOB_OK tJava_5 -> tJava_8

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tJava_9()  # COMPONENT_OK tJava_8 -> tJava_9
    sj_tJava_6()  # SUBJOB_OK tJava_8 -> tJava_6

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MIN(last_load_date) AS last_load_date
FROM (
  SELECT
    MAX(created_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = 'customer_master_maximus_2' AND `status` = 'success'
  UNION ALL
  SELECT
    MAX(last_load_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = 'customer_master_maximus_2' AND `status` = 'success'
) AS ab
"""), ['last_load_date'])
    df_row8 = talend_schema(df_row8, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row8.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row8 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
            context.incrementalload = True
        else:
            context.last_load_date = None
            context.incrementalload = False
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
        print(jstr(jconcat('Incremental Flag: ', context.incrementalload)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = 0
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_8_NB_LINE_UPDATED')

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_6 -> tFixedFlowInput_2

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row16 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row16.alias('row16')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row16.moment").alias('moment'),
    F.col("row16.pid").alias('pid'),
    F.col("row16.root_pid").alias('root_pid'),
    F.col("row16.father_pid").alias('father_pid'),
    F.col("row16.project").alias('project'),
    F.col("row16.job").alias('job'),
    F.col("row16.context").alias('context'),
    F.col("row16.priority").alias('priority'),
    F.col("row16.type").alias('type'),
    F.col("row16.origin").alias('origin'),
    F.col("row16.message").alias('message'),
    F.col("row16.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row16.moment").alias('moment'),
    F.col("row16.job").alias('job_name'),
    F.col("row16.message").alias('message'),
    F.col("row16.root_pid").alias('root_pid')
)
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system2).alias('sourcesystem'),
    F.lit(context.target_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_10
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tJavaRow tJavaRow_2
    row16 = single_row(df_row16)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row16['message']
        job_name = row16['job']
        error_time = row16['moment']
        root_pid = row16['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row17 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row17.collect():  # Talend sends one mail per incoming row
        row17 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (customer_master)
    # tPostgresqlInput tDBInput_6 is deactivated in Talend
    pass

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('The job has failed due to a connection error', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('The job has failed due to a connection error', 4)

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    tDie('The job has failed due to a connection error', 4)


# COMMAND ----------

def main():
    try:
        sj_tPrejob_1()
    except Exception as _exc:
        sj_tLogCatcher_1(_exc)
        raise
    finally:
        sj_tPostjob_1()


run_job(main)
