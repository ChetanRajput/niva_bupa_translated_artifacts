# Databricks notebook source
# Translated from Talend job customer_master_maximus_1 0.11 (customer_master_maximus_phoenix/process/customer_master_maximus_1_0.11.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'customer_master_maximus_1'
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
 'sourcedbserver': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'table_name': 'String',
 'target_table_name': 'String',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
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
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'load_from_date': '1/1/1900 0:00',
 'source_system': 'maximus',
 'source_system2': 'phoenix',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbmainschema2': 'PHOENIX',
 'sourcedbserver': '172.23.119.185',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'customer_master',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'last_load_date': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': None,
 'last_load_date2': None,
 'hist_table_name': 'customer_master_hist',
 'config_file_path': None,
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
    context.source_table_name = 'MR_MEMBER'
    context.target_table_name = 'customer_master'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_5()  # SUBJOB_OK tJava_1 -> tJava_5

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

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (MR_MEMBER AND MR_CUSTOMER_TBL)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row78 = by_position(read_sql(f"""
SELECT
  a.`TITLE` AS title_s160,
  CONCAT(
    COALESCE(a.`FIRST_NAME`, ''),
    ' ',
    COALESCE(a.`MIDDLE_NAME`, ''),
    ' ',
    COALESCE(a.`LAST_NAME`, '')
  ) AS name_s161,
  a.`FIRST_NAME` AS first_name_s161,
  a.`MIDDLE_NAME` AS middle_name_s161,
  a.`LAST_NAME` AS last_name_s161,
  a.`DOB` AS dob_s163,
  a.`SEX` AS gender_s164,
  a.`HEIGHT` AS height_s165,
  a.`WEIGHT` AS weight_s166,
  c.`EDESC` AS nationality_s167,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`PHONE_NO3`
    ELSE a.`MBR_MOBILE_NO`
  END AS mobile_number_s176,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`CUST_EMAIL`
    ELSE a.`EMAIL`
  END AS email_id_s177,
  a.`COI` AS certificate_number,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`PHONE_NO1`
    ELSE NULL
  END AS alternate_number1,
  a.`MBR_ANNUAL_INCOME` AS annual_income,
  a.`OCCUPATION` AS occupation,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`MARITAL_STATUS`
    ELSE NULL
  END AS marital_status,
  a.`EDUCATION` AS education_details,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`PEP_LIFEINSURED`
    ELSE NULL
  END AS pep,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`PHONE_NO2`
    ELSE NULL
  END AS alternate_number2,
  a.`MBRSHP_NO` AS membership_id_s015,
  COALESCE(a.`MBR_NO`, 'NA') AS member_no_s016,
  b.`PIVOTAL_ID` AS customer_id_s013,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` <> 'Y'
    THEN 'Y'
    ELSE 'N'
  END AS is_proposer,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` <> 'Y'
    THEN 'Y'
    ELSE 'N'
  END AS is_proposer_insured,
  a.`CONT_NO` AS cont_no,
  a.`CRT_DATE`,
  a.`UPD_DATE`,
  d.`EDESC` AS `relationship_with_proposer`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL AS b
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER AS a
  ON a.`CONT_NO` = b.`CONT_NO`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS c
  ON a.`NATIONALITY` = c.`SYS_CODE` AND c.`SYS_TYPE` = 'NATIONALITY'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS d
  ON a.`MBR_TYPE` = d.`SYS_CODE` AND d.`SYS_TYPE` = 'MEMBER_TYPE'
WHERE
  NOT a.`CONT_NO` IN (
    SELECT
      `CONT_NO`
    FROM (
      SELECT
        `CONT_NO`,
        COUNT(DISTINCT `MBR_NO`)
      FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER
      WHERE
        `MBR_TYPE` = 'A' AND `CONT_NO` LIKE '3%'
      GROUP BY
        `CONT_NO`
      HAVING
        COUNT(DISTINCT `MBR_NO`) > 1
    ) AS ab
  ) /* limit 1 */ /* where a.\"UPD_DATE\">='2024-08-01 00:00:00' */ /* limit 5000 */
"""), ['title_s160', 'name_s161', 'first_name_s161', 'middle_name_s161', 'last_name_s161', 'dob_s163', 'gender_s164', 'height_s165', 'weight_s166', 'nationality_s167', 'mobile_number_s176', 'email_id_s177', 'certificate_number', 'alternate_number1', 'annual_income', 'occupation', 'maritual_status', 'education_details', 'pep', 'alternate_number2', 'membership_id_s015', 'member_no_s016', 'customer_id_s013', 'is_proposer', 'is_proposer_insured', 'cont_no', 'CRT_DATE', 'UPD_DATE', 'relationship_with_proposer'])
    df_row78 = talend_schema(df_row78, [('title_s160', 'String'), ('name_s161', 'String'), ('first_name_s161', 'String'), ('middle_name_s161', 'String'), ('last_name_s161', 'String'), ('dob_s163', 'Date'), ('gender_s164', 'String'), ('height_s165', 'BigDecimal'), ('weight_s166', 'BigDecimal'), ('nationality_s167', 'String'), ('mobile_number_s176', 'String'), ('email_id_s177', 'String'), ('certificate_number', 'String'), ('alternate_number1', 'String'), ('annual_income', 'BigDecimal'), ('occupation', 'String'), ('maritual_status', 'String'), ('education_details', 'String'), ('pep', 'String'), ('alternate_number2', 'String'), ('membership_id_s015', 'String'), ('member_no_s016', 'String'), ('customer_id_s013', 'String'), ('is_proposer', 'String'), ('is_proposer_insured', 'String'), ('cont_no', 'String'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('relationship_with_proposer', 'String')])
    globalMap["tDBInput_1_NB_LINE"] = df_row78.count()
    # --- tMap tMap_1 (segregating_input)
    _m = df_row78.alias('row78')
    _m = _m.withColumn("__var_email_flg", F.when(ISNULL(F.col("row78.email_id_s177")), F.lit(True)).otherwise(isEmailValid(F.col("row78.email_id_s177"))))
    _m = _m.withColumn("__var_mobile_flg", F.when(ISNULL(F.col("row78.mobile_number_s176")), F.lit(True)).otherwise(isMobilevalid(F.col("row78.mobile_number_s176"))))
    _m = _m.withColumn("__var_title_flg", F.when(ISNULL(F.col("row78.title_s160")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_name_flg", F.when(ISNULL(F.col("row78.name_s161")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_first_name_flg", F.when(ISNULL(F.col("row78.first_name_s161")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_middle_name_flg", F.when(ISNULL(F.col("row78.middle_name_s161")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_last_name_flg", F.when(ISNULL(F.col("row78.last_name_s161")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_dob_flg", F.when(ISNULL(F.col("row78.dob_s163")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_nationality_flg", F.when(ISNULL(F.col("row78.nationality_s167")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_membership_flg", F.when(ISNULL(F.col("row78.membership_id_s015")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_dob_date_flg", F.when(ISNULL(F.col("row78.dob_s163")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_member_no_flg", F.when(ISNULL(F.col("row78.member_no_s016")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_customer_flg", F.when(ISNULL(F.col("row78.customer_id_s013")), F.lit(False)).otherwise(F.lit(True)))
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
    df_row1 = _m.select(
    F.col("row78.title_s160").alias('title_s160'),
    F.col("row78.name_s161").alias('name_s161'),
    F.col("row78.first_name_s161").alias('first_name_s161'),
    F.col("row78.middle_name_s161").alias('middle_name_s161'),
    F.col("row78.last_name_s161").alias('last_name_s161'),
    F.col("row78.dob_s163").alias('dob_s163'),
    F.col("row78.gender_s164").alias('gender_s164'),
    F.col("row78.height_s165").alias('height_s165'),
    F.col("row78.weight_s166").alias('weight_s166'),
    F.col("row78.nationality_s167").alias('nationality_s167'),
    F.col("row78.mobile_number_s176").alias('mobile_number_s176'),
    F.col("row78.email_id_s177").alias('email_id_s177'),
    F.col("row78.membership_id_s015").alias('membership_id_s015'),
    F.col("row78.member_no_s016").alias('member_no_s016'),
    F.col("row78.customer_id_s013").alias('customer_id_s013'),
    F.col("row78.is_proposer").alias('is_proposer'),
    F.col("row78.is_proposer_insured").alias('is_proposer_insured'),
    F.col("row78.certificate_number").alias('certificate_number'),
    F.col("row78.alternate_number1").alias('alternate_number1'),
    F.col("row78.annual_income").alias('annual_income'),
    F.col("row78.occupation").alias('occupation'),
    F.col("row78.maritual_status").alias('maritual_status'),
    F.col("row78.education_details").alias('education_details'),
    F.col("row78.pep").alias('pep'),
    F.col("row78.alternate_number2").alias('alternate_number2'),
    F.col("row78.cont_no").alias('cont_no'),
    F.col("row78.CRT_DATE").alias('CRT_DATE'),
    F.col("row78.UPD_DATE").alias('UPD_DATE'),
    F.col("row78.relationship_with_proposer").alias('relationship_with_proposer')
)
    df_invalid_rejected_flow = _m.select(
    F.col("row78.membership_id_s015").alias('membership_id_s015'),
    F.col("row78.cont_no").alias('cont_no'),
    F.col("row78.mobile_number_s176").alias('mobile_number_s176'),
    F.col("row78.email_id_s177").alias('email_id_s177'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row78.dob_s163").alias('dob_s163')
)
    df_madatory_rejected_flow = _m.filter(F.lit(False)).select(
    F.col("row78.membership_id_s015").alias('membership_id_s015'),
    F.col("row78.cont_no").alias('cont_no'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out1 = _m.select(
    F.lit(None).alias('entity_id'),
    F.col("row1.title_s160").alias('title'),
    F.col("row1.name_s161").alias('name'),
    F.col("row1.first_name_s161").alias('first_name'),
    F.col("row1.middle_name_s161").alias('middle_name'),
    F.col("row1.last_name_s161").alias('last_name'),
    F.col("row1.dob_s163").alias('dob'),
    F.lit(None).alias('age'),
    F.col("row1.gender_s164").alias('gender'),
    F.col("row1.height_s165").alias('height'),
    F.col("row1.weight_s166").alias('weight'),
    F.col("row1.nationality_s167").alias('nationality'),
    F.lit(None).alias('landlinenumber'),
    F.col("row1.mobile_number_s176").alias('mobile_number'),
    F.col("row1.email_id_s177").alias('email_id'),
    F.col("row1.certificate_number").alias('certificate_number'),
    F.col("row1.alternate_number1").alias('alternate_number1'),
    F.col("row1.annual_income").alias('annual_income'),
    F.col("row1.occupation").alias('occupation'),
    F.col("row1.maritual_status").alias('marital_status'),
    F.col("row1.education_details").alias('education_details'),
    F.lit(None).alias('citizenship'),
    F.col("row1.pep").alias('pep'),
    F.col("row1.alternate_number2").alias('alternate_number2'),
    F.col("row1.membership_id_s015").alias('membership_id'),
    F.col("row1.member_no_s016").alias('member_no'),
    F.col("row1.customer_id_s013").alias('customer_id'),
    F.col("row1.is_proposer").alias('is_proposer'),
    F.col("row1.is_proposer_insured").alias('is_proposer_insured'),
    F.lit('no').alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.cont_no").alias('cont_no'),
    F.lit('NA').alias('application_form_id'),
    F.lit('NA').alias('partner_fls_name'),
    F.lit('NA').alias('application_no'),
    F.col("row1.CRT_DATE").alias('create_datetime_src'),
    F.col("row1.UPD_DATE").alias('upd_datetime_src'),
    F.col("row1.relationship_with_proposer").alias('relationship_with_proposer')
)
    # --- tPostgresqlOutput tDBOutput_1 (customer_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_out1.select(F.col("entity_id").alias("entity_id"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("gender").alias("gender"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("nationality").alias("nationality"), F.col("landlinenumber").alias("landlinenumber"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("certificate_number").alias("certificate_number"), F.col("alternate_number1").alias("alternate_number1"), F.col("annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("marital_status").alias("marital_status"), F.col("education_details").alias("education_details"), F.col("citizenship").alias("citizenship"), F.col("pep").alias("pep"), F.col("alternate_number2").alias("alternate_number2"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("is_proposer").alias("is_proposer"), F.col("is_proposer_insured").alias("is_proposer_insured"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("cont_no").alias("cont_no"), F.col("application_form_id").alias("application_form_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("application_no").alias("application_no"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("relationship_with_proposer").alias("relationship_with_proposer")), _t, 'INSERT', keys=['member_no', 'cont_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1 (invalid_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_Main1 = write_json_field(df_invalid_rejected_flow, 'root', root_tag='rootTag', remove_root=True, elements=[('membership_id_s015', 'membership_id_s015', True), ('cont_no', 'cont_no', False), ('mobile_number_s176', 'mobile_number_s176', False), ('email_id_s177', 'email_id_s177', False), ('dob_s163', 'dob_s163', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_3 (invalid_record_with_data)
    _m = df_Main1.alias('Main1')
    df_invalid_reject = _m.select(
    F.col("Main1.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("Main1.source_field").alias('source_field'),
    F.col("Main1.root").alias('rejected_record'),
    F.col("Main1.rejection_reason").alias('rejection_reason'),
    F.lit('user_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_2 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_invalid_reject.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_madatory_rejected_flow, 'root', root_tag='rootTag', remove_root=True, elements=[('membership_id_s015', 'membership_id_s015', True), ('cont_no', 'cont_no', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('membership_id_s015', 'membership_id_s015')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'membership_id_s015'])
    # --- tMap tMap_4 (invalid_record_without_data)
    _m = df_row2.alias('row2')
    df_mandatory_reject = _m.select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('user_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_3 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_mandatory_reject.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_5 -> tDBInput_2
    sj_tJava_4()  # SUBJOB_OK tJava_5 -> tJava_4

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
    `job_name` = '{jobName}' AND `status` = 'success'
  UNION ALL
  SELECT
    MAX(last_load_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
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
    sj_tJava_8()  # COMPONENT_OK tJavaRow_1 -> tJava_8

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_1
    sj_tJava_7()  # SUBJOB_OK tJava_4 -> tJava_7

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
    sj_tJava_6()  # COMPONENT_OK tDBOutput_4 -> tJava_6

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_6 -> tDBInput_3

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row12 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
"""), ['max_id'])
    df_row12 = talend_schema(df_row12, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_2 (max_rejection_id)
    _rows_out = []
    for _r in df_row12.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row12 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_7 -> tJava_14
        sj_tJava_14()
    if context.incrementalload:  # RunIf tJava_7 -> tJava_15
        sj_tJava_15()
    sj_tDBClose_4()  # SUBJOB_OK tJava_7 -> tDBClose_4

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (MR_MEMBER AND MR_CUSTOMER_TBL)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row4 = by_position(read_sql(f"""
SELECT
  a.`TITLE` AS title_s160,
  CONCAT(
    COALESCE(a.`FIRST_NAME`, ''),
    ' ',
    COALESCE(a.`MIDDLE_NAME`, ''),
    ' ',
    COALESCE(a.`LAST_NAME`, '')
  ) AS name_s161,
  a.`FIRST_NAME` AS first_name_s161,
  a.`MIDDLE_NAME` AS middle_name_s161,
  a.`LAST_NAME` AS last_name_s161,
  a.`DOB` AS dob_s163,
  a.`SEX` AS gender_s164,
  a.`HEIGHT` AS height_s165,
  a.`WEIGHT` AS weight_s166,
  c.`EDESC` AS nationality_s167,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`PHONE_NO3`
    ELSE a.`MBR_MOBILE_NO`
  END AS mobile_number_s176,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`CUST_EMAIL`
    ELSE a.`EMAIL`
  END AS email_id_s177,
  a.`COI` AS certificate_number,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`PHONE_NO1`
    ELSE NULL
  END AS alternate_number1,
  a.`MBR_ANNUAL_INCOME` AS annual_income,
  a.`OCCUPATION` AS occupation,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`MARITAL_STATUS`
    ELSE NULL
  END AS marital_status,
  a.`EDUCATION` AS education_details,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`PEP_LIFEINSURED`
    ELSE NULL
  END AS pep,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` = 'N'
    THEN b.`PHONE_NO2`
    ELSE NULL
  END AS alternate_number2,
  a.`MBRSHP_NO` AS membership_id_s015,
  COALESCE(a.`MBR_NO`, 'NA') AS member_no_s016,
  b.`PIVOTAL_ID` AS customer_id_s013,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` <> 'Y'
    THEN 'Y'
    ELSE 'N'
  END AS is_proposer,
  CASE
    WHEN a.`MBR_TYPE` IN ('A', 'E') AND b.`PROP_NOT_INS` <> 'Y'
    THEN 'Y'
    ELSE 'N'
  END AS is_proposer_insured,
  a.`CONT_NO` AS cont_no,
  a.`CRT_DATE`,
  a.`UPD_DATE`,
  d.`EDESC` AS `relationship_with_proposer`
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL AS b
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER AS a
  ON a.`CONT_NO` = b.`CONT_NO`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS c
  ON a.`NATIONALITY` = c.`SYS_CODE` AND c.`SYS_TYPE` = 'NATIONALITY'
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.SY_SYS_CODE AS d
  ON a.`MBR_TYPE` = d.`SYS_CODE` AND d.`SYS_TYPE` = 'MEMBER_TYPE'
WHERE
  (
    a.`UPD_DATE` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR b.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
  AND NOT a.`CONT_NO` IN (
    SELECT
      `CONT_NO`
    FROM (
      SELECT
        `CONT_NO`,
        COUNT(DISTINCT `MBR_NO`)
      FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER
      WHERE
        `MBR_TYPE` = 'A' AND `CONT_NO` LIKE '3%' AND `UPD_DATE` > '{context.last_load_date}'
      GROUP BY
        `CONT_NO`
      HAVING
        COUNT(DISTINCT `MBR_NO`) > 1
    ) AS ab
  )
"""), ['title_s160', 'name_s161', 'first_name_s161', 'middle_name_s161', 'last_name_s161', 'dob_s163', 'gender_s164', 'height_s165', 'weight_s166', 'nationality_s167', 'mobile_number_s176', 'email_id_s177', 'certificate_number', 'alternate_number1', 'annual_income', 'occupation', 'maritual_status', 'education_details', 'pep', 'alternate_number2', 'membership_id_s015', 'member_no_s016', 'customer_id_s013', 'is_proposer', 'is_proposer_insured', 'cont_no', 'CRT_DATE', 'UPD_DATE', 'relationship_with_proposer'])
    df_row4 = talend_schema(df_row4, [('title_s160', 'String'), ('name_s161', 'String'), ('first_name_s161', 'String'), ('middle_name_s161', 'String'), ('last_name_s161', 'String'), ('dob_s163', 'Date'), ('gender_s164', 'String'), ('height_s165', 'BigDecimal'), ('weight_s166', 'BigDecimal'), ('nationality_s167', 'String'), ('mobile_number_s176', 'String'), ('email_id_s177', 'String'), ('certificate_number', 'String'), ('alternate_number1', 'String'), ('annual_income', 'BigDecimal'), ('occupation', 'String'), ('maritual_status', 'String'), ('education_details', 'String'), ('pep', 'String'), ('alternate_number2', 'String'), ('membership_id_s015', 'String'), ('member_no_s016', 'String'), ('customer_id_s013', 'String'), ('is_proposer', 'String'), ('is_proposer_insured', 'String'), ('cont_no', 'String'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('relationship_with_proposer', 'String')])
    globalMap["tDBInput_5_NB_LINE"] = df_row4.count()
    # --- tMap tMap_6 (segregating_input)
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
    df_out8 = _m.select(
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
    F.col("row4.mobile_number_s176").alias('mobile_number_s176'),
    F.col("row4.email_id_s177").alias('email_id_s177'),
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
    F.col("row4.UPD_DATE").alias('UPD_DATE'),
    F.col("row4.relationship_with_proposer").alias('relationship_with_proposer')
)
    df_copyOfinvalid_rejected_flow = _m.filter(F.lit(False)).select(
    F.col("row4.membership_id_s015").alias('membership_id_s015'),
    F.col("row4.mobile_number_s176").alias('mobile_number_s176'),
    F.col("row4.email_id_s177").alias('email_id_s177'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row4.dob_s163").alias('dob_s163'),
    F.col("row4.cont_no").alias('cont_no')
)
    df_copyOfmadatory_rejected_flow = _m.filter(F.lit(False)).select(
    F.col("row4.membership_id_s015").alias('membership_id_s015'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row4.cont_no").alias('cont_no')
)
    # --- tMap tMap_7
    _m = df_out8.alias('out8')
    df_out6 = _m.select(
    F.lit(None).alias('entity_id'),
    F.col("out8.title_s160").alias('title'),
    F.col("out8.name_s161").alias('name'),
    F.col("out8.first_name_s161").alias('first_name'),
    F.col("out8.middle_name_s161").alias('middle_name'),
    F.col("out8.last_name_s161").alias('last_name'),
    F.col("out8.dob_s163").alias('dob'),
    F.lit(None).alias('age'),
    F.col("out8.gender_s164").alias('gender'),
    F.col("out8.height_s165").alias('height'),
    F.col("out8.weight_s166").alias('weight'),
    F.col("out8.nationality_s167").alias('nationality'),
    F.lit(None).alias('landlinenumber'),
    F.col("out8.mobile_number_s176").alias('mobile_number'),
    F.col("out8.email_id_s177").alias('email_id'),
    F.col("out8.certificate_number").alias('certificate_number'),
    F.col("out8.alternate_number1").alias('alternate_number1'),
    F.col("out8.annual_income").alias('annual_income'),
    F.col("out8.occupation").alias('occupation'),
    F.col("out8.maritual_status").alias('marital_status'),
    F.col("out8.education_details").alias('education_details'),
    F.lit(None).alias('citizenship'),
    F.col("out8.pep").alias('pep'),
    F.col("out8.alternate_number2").alias('alternate_number2'),
    F.col("out8.membership_id_s015").alias('membership_id'),
    F.col("out8.member_no_s016").alias('member_no'),
    F.col("out8.customer_id_s013").alias('customer_id'),
    F.col("out8.is_proposer").alias('is_proposer'),
    F.col("out8.is_proposer_insured").alias('is_proposer_insured'),
    F.lit('no').alias('deletion_status'),
    F.lit(context.source_system).alias('source_application'),
    F.col("out8.cont_no").alias('cont_no'),
    F.lit('NA').alias('application_form_id'),
    F.lit('NA').alias('partner_fls_name'),
    F.col("out8.relationship_with_proposer").alias('relationship_with_proposer'),
    F.col("out8.CRT_DATE").alias('create_datetime_src'),
    F.col("out8.UPD_DATE").alias('upd_datetime_src'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('NA').alias('application_no')
)
    # --- tPostgresqlOutput tDBOutput_18 (customer_master)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_out6.select(F.col("entity_id").alias("entity_id"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("gender").alias("gender"), F.col("height").alias("height"), F.col("weight").alias("weight"), F.col("nationality").alias("nationality"), F.col("landlinenumber").alias("landlinenumber"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("certificate_number").alias("certificate_number"), F.col("alternate_number1").alias("alternate_number1"), F.col("annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("marital_status").alias("marital_status"), F.col("education_details").alias("education_details"), F.col("citizenship").alias("citizenship"), F.col("pep").alias("pep"), F.col("alternate_number2").alias("alternate_number2"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("is_proposer").alias("is_proposer"), F.col("is_proposer_insured").alias("is_proposer_insured"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("cont_no").alias("cont_no"), F.col("application_form_id").alias("application_form_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("application_no").alias("application_no")), _t, 'UPDATE_OR_INSERT', keys=['member_no', 'cont_no'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_18_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_3 (invalid_record_json)
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row5 = write_json_field(df_copyOfinvalid_rejected_flow, 'root', root_tag='rootTag', remove_root=True, elements=[('membership_id_s015', 'membership_id_s015', True), ('mobile_number_s176', 'mobile_number_s176', False), ('email_id_s177', 'email_id_s177', False), ('dob_s163', 'dob_s163', False), ('cont_no', 'cont_no', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_8 (invalid_record_with_data)
    _m = df_row5.alias('row5')
    df_copyOfinvalid_reject = _m.select(
    F.col("row5.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row5.source_field").alias('source_field'),
    F.col("row5.root").alias('rejected_record'),
    F.col("row5.rejection_reason").alias('rejection_reason'),
    F.lit('user_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_7 (invalid_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfinvalid_reject.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_4
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row6 = write_json_field(df_copyOfmadatory_rejected_flow, 'root', root_tag='rootTag', remove_root=True, elements=[('membership_id_s015', 'membership_id_s015', True), ('cont_no', 'cont_no', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id'), ('membership_id_s015', 'membership_id_s015')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id', 'membership_id_s015'])
    # --- tMap tMap_9 (invalid_record_without_data)
    _m = df_row6.alias('row6')
    df_copyOfmandatory_reject = _m.select(
    F.col("row6.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row6.source_field").alias('source_field'),
    F.col("row6.root").alias('rejected_record'),
    F.col("row6.rejection_reason").alias('rejection_reason'),
    F.lit('user_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_8 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfmandatory_reject.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_7()  # COMPONENT_OK tJava_8 -> tDBInput_7

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (MR_MEMBER AND MR_CUSTOMER_TBL)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  MAX(A.`UPD_DATE`) AS last_load_date2
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER AS A
INNER JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_CUSTOMER_TBL AS B
  ON A.`CONT_NO` = B.`CONT_NO`
"""), ['last_load_date2'])
    df_row9 = talend_schema(df_row9, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row11 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss.SSS', context.last_load_date2),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_10 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_2 -> tDBRow_1

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3
    sj_tJava_12()  # SUBJOB_OK tJava_10 -> tJava_12

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_11 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_2_NB_LINE_INSERTED') + globalMap.get('tDBOutput_3_NB_LINE_INSERTED')) > 0):  # RunIf tJava_11 -> tDBInput_8
        sj_tDBInput_8()

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    pass  # Talend placeholder code
    if context.incrementalload:  # RunIf tJava_12 -> tJava_13
        sj_tJava_13()
    if (not context.incrementalload):  # RunIf tJava_12 -> tJava_11
        sj_tJava_11()

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_7_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_INSERTED')) > 0):  # RunIf tJava_13 -> tDBInput_9
        sj_tDBInput_9()

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_8 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row15 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(rejection_reason) = 0
    THEN NULL
    ELSE ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '')
  END AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row15 = talend_schema(df_row15, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_4
    _rows_out = []
    for _r in df_row15.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row15 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_2_NB_LINE_INSERTED') + globalMap.get('tDBOutput_3_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_3()  # SUBJOB_OK tDBInput_8 -> tSendMail_3

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_9 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row14 = by_position(read_sql(f"""
SELECT
  CASE
    WHEN COUNT(rejection_reason) = 0
    THEN NULL
    ELSE ARRAY_JOIN(COLLECT_LIST(CAST(rejection_reason AS STRING)), '')
  END AS rejection_reason
FROM (
  SELECT DISTINCT
    rejection_reason
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.rejected_records_table}`
  WHERE
    processed_by = '{jobName}' AND CAST(insert_datetime AS DATE) = CURRENT_DATE
) AS z
"""), ['rejection_reason'])
    df_row14 = talend_schema(df_row14, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row14.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row14 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_7_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_9 -> tSendMail_4

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_1_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_1_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_5_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBInput_4_NB_LINE')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tDBInput_10()  # COMPONENT_OK tJava_14 -> tDBInput_10
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_14 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    sj_tDBInput_11()  # COMPONENT_OK tJava_15 -> tDBInput_11
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_15 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_9_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_5_NB_LINE_UPDATED')

def sj_tDBInput_10():
    """Talend subjob starting at tDBInput_10."""
    globalMap["__current_component"] = 'tDBInput_10'
    # --- tPostgresqlInput tDBInput_10 (MR_MEMBER)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row19 = by_position(read_sql(f"""
SELECT
  `CONT_NO`
FROM (
  SELECT
    `CONT_NO`,
    COUNT(DISTINCT `MBR_NO`)
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER
  WHERE
    `MBR_TYPE` = 'A' AND `CONT_NO` LIKE '3%'
  GROUP BY
    `CONT_NO`
  HAVING
    COUNT(DISTINCT `MBR_NO`) > 1
) AS ab
"""), ['CONT_NO'])
    df_row19 = talend_schema(df_row19, [('CONT_NO', 'String')])
    # --- tWriteJSONField tWriteJSONField_5
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row20 = write_json_field(df_row19, 'root', root_tag='rootTag', remove_root=True, elements=[('CONT_NO', 'CONT_NO', True)], groups=[]).select(['root'])
    # --- tMap tMap_11
    _m = df_row20.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row20')
    _m = sequence_when(_m, "__seq_rejected_records_rejection_id", 's1', (context.max_rejection_id + 1), 1, F.lit(True), F.lit(None))  # Numeric.sequence, row by row
    df_rejected_records = _m.select(
    F.col("__seq_rejected_records_rejection_id").alias('rejection_id'),
    F.lit('MR_MEMBER').alias('source_table'),
    F.lit('CONT_NO').alias('source_field'),
    F.col("row20.root").alias('rejected_record'),
    F.lit("same policy has more than one applicant's/proposer").alias('rejection_reason'),
    F.lit('customer_master_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_14 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.rejected_records"
    _res = write_delta(df_rejected_records.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_14_" + _k] = _v
    sj_tDBInput_1()  # SUBJOB_OK tDBInput_10 -> tDBInput_1

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_11 (MR_MEMBER)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row21 = by_position(read_sql(f"""
SELECT
  `CONT_NO`
FROM (
  SELECT
    `CONT_NO`,
    COUNT(DISTINCT `MBR_NO`)
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.MR_MEMBER
  WHERE
    `MBR_TYPE` = 'A' AND `CONT_NO` LIKE '3%' AND `UPD_DATE` > '{context.last_load_date}'
  GROUP BY
    `CONT_NO`
  HAVING
    COUNT(DISTINCT `MBR_NO`) > 1
) AS ab
"""), ['CONT_NO'])
    df_row21 = talend_schema(df_row21, [('CONT_NO', 'String')])
    # --- tWriteJSONField tWriteJSONField_6
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row22 = write_json_field(df_row21, 'root', root_tag='rootTag', remove_root=False, elements=[('CONT_NO', 'CONT_NO', True)], groups=[]).select(['root'])
    # --- tMap tMap_12
    _m = df_row22.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row22')
    _m = sequence_when(_m, "__seq_copyOfrejected_records_rejection_id", 's1', (context.max_rejection_id + 1), 1, F.lit(True), F.lit(None))  # Numeric.sequence, row by row
    df_copyOfrejected_records = _m.select(
    F.col("__seq_copyOfrejected_records_rejection_id").alias('rejection_id'),
    F.lit('MR_MEMBER').alias('source_table'),
    F.lit('CONT_NO').alias('source_field'),
    F.col("row22.root").alias('rejected_record'),
    F.lit("same policy has more than one applicant's/proposer").alias('rejection_reason'),
    F.lit('customer_master_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_15 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.rejected_records"
    _res = write_delta(df_copyOfrejected_records.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_15_" + _k] = _v
    sj_tDBInput_5()  # SUBJOB_OK tDBInput_11 -> tDBInput_5

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row16 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_10
    _m = df_row16.alias('row16')
    df_copyOfout1 = _m.select(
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
    df_out = _m.select(
    F.lit(jobName).alias('job_name'),
    F.lit(context.target_table_name).alias('table_name'),
    F.lit('failed').alias('status'),
    F.lit(context.starttime).alias('created_date'),
    getCurrentDate().alias('modified_date'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(pid).alias('pid'),
    F.lit(fatherPid).alias('father_pid')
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
    # --- tPostgresqlOutput tDBOutput_12
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_13
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_13_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_17
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_17_" + _k] = _v
    # --- tJavaRow tJavaRow_6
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
    # --- tSendMail tSendMail_5
    for _r in df_row17.collect():  # Talend sends one mail per incoming row
        row17 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    try:
        tDie('The job has failed due to a connection error', 4)
    except Exception as _die:
        sj_tLogCatcher_1(_die)
        job_exit(4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    try:
        tDie('The job has failed due to a connection error', 4)
    except Exception as _die:
        sj_tLogCatcher_1(_die)
        job_exit(4)

def sj_tDie_3():
    """Talend subjob starting at tDie_3."""
    globalMap["__current_component"] = 'tDie_3'
    # --- tDie tDie_3
    try:
        tDie('The job has failed due to a connection error', 4)
    except Exception as _die:
        sj_tLogCatcher_1(_die)
        job_exit(4)

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (customer_master_hist)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.hist_table_name}` (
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
)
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
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}'
  AND source_application = 'maximus'
  AND membership_id <> customer_id
""")

def sj_tDBClose_4():
    """Talend subjob starting at tDBClose_4."""
    globalMap["__current_component"] = 'tDBClose_4'
    # --- tPostgresqlClose tDBClose_4 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_4()  # COMPONENT_OK tDBClose_4 -> tDBConnection_4

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (postgre_ods)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_5()  # COMPONENT_OK tDBConnection_4 -> tDBClose_5

def sj_tDBClose_5():
    """Talend subjob starting at tDBClose_5."""
    globalMap["__current_component"] = 'tDBClose_5'
    # --- tPostgresqlClose tDBClose_5 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_5: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_5()  # COMPONENT_OK tDBClose_5 -> tDBConnection_5

def sj_tDBConnection_5():
    """Talend subjob starting at tDBConnection_5."""
    globalMap["__current_component"] = 'tDBConnection_5'
    # --- tPostgresqlConnection tDBConnection_5 (log_db)
    # tPostgresqlConnection tDBConnection_5: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_9()  # SUBJOB_OK tDBConnection_5 -> tJava_9


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
