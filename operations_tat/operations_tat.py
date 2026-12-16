# Databricks notebook source
# Translated from Talend job operations_tat 0.12 (operations_tat/process/operations_tat_0.12.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'operations_tat'
CONTEXT_TYPES = {'config_file_path': 'String',
 'control_table': 'String',
 'error_logs_table': 'String',
 'ods_data_load_status_table': 'String',
 'rejected_records_table': 'String',
 'dayscount': 'Integer',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'saltkey': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'endtime': 'Date',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_system2': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'sourcedbserver': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'sourcedbmainschema3': 'String',
 'delta_table_name': 'String',
 'last_load_date': 'String',
 'configfile_path': 'String'}
CONTEXT_DEFAULTS = {'config_file_path': '',
 'control_table': 'control_prod',
 'error_logs_table': 'error_logs',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'rejected_records_table': 'rejected_records',
 'dayscount': None,
 'dbdatabase': '',
 'dbschema': '',
 'dbservicename': '',
 'enddateload': '',
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'saltkey': '',
 'startdateload': '',
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_operations',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'endtime': None,
 'load_from_date': '1900-01-01 00:00',
 'source_system': 'ODS',
 'source_system2': '',
 'source_table_name': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'cur_sales',
 'sourcedbmainschema2': 'cur_operations',
 'sourcedbserver': '172.23.119.186',
 'table_name': '',
 'target_table_name': 'operations_tat',
 'sourcedbmainschema3': 'cur_finance',
 'delta_table_name': 'operations_tat_delta',
 'last_load_date': '',
 'configfile_path': '"/home/nivanewbi/context_operations_tat.csv"'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.secretkey = get_secret(dbutils, 'secretkey', env)  # enable if a non-Delta source needs it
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
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tJava_4()  # SUBJOB_OK tJava_1 -> tJava_4

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods2)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_2()  # COMPONENT_ERROR tDBConnection_2 -> tJava_2
        sj_tDie_2()  # COMPONENT_ERROR tDBConnection_2 -> tDie_2
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_1()  # COMPONENT_OK tJava_2 -> tSendMail_1

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_ods1)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_1 -> tJava_3
        sj_tDie_1()  # COMPONENT_ERROR tDBConnection_1 -> tDie_1
        raise
    sj_tDBConnection_2()  # COMPONENT_OK tDBConnection_1 -> tDBConnection_2

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_3 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (operations_tat_delta)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row6 = by_position(read_sql(f"""
WITH tat AS (
  /* your union logic remains unchanged */
  SELECT
    policy_number,
    policy_issuance_date AS max_tat,
    tat_tranaction_date AS min_tat
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  UNION ALL
  SELECT
    policy_number,
    email_start_dat AS max_tat,
    create_datetime_src AS min_tat
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  UNION ALL
  SELECT
    policy_number,
    sms_sent_date AS max_tat,
    application_logged_date AS min_tat
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  UNION ALL
  SELECT
    policy_number,
    NULL AS max_tat,
    app_inward_date AS min_tat
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  WHERE
    app_inward_date IS NOT NULL
  UNION ALL
  SELECT
    policy_number,
    NULL AS max_tat,
    customer_signed_date AS min_tat
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  WHERE
    customer_signed_date IS NOT NULL
), tat_date AS (
  SELECT
    policy_number,
    MAX(CASE WHEN max_tat > '1900-01-01' THEN max_tat END) AS raw_max_tat_date,
    MIN(CASE WHEN min_tat > '1900-01-01' THEN min_tat END) AS raw_min_tat_date
  FROM tat
  GROUP BY
    policy_number
), adjusted_tat AS (
  SELECT
    policy_number,
    raw_max_tat_date,
    raw_min_tat_date,
    CASE
      WHEN CONCAT(
        DATE_FORMAT(CAST(raw_max_tat_date AS TIMESTAMP), 'HH:mm:ss'),
        CASE
          WHEN PMOD(UNIX_MICROS(CAST(raw_max_tat_date AS TIMESTAMP)), 1000000) = 0
          THEN ''
          ELSE CONCAT(
            '.',
            TRIM(TRAILING '0' FROM LPAD(
              CAST(PMOD(UNIX_MICROS(CAST(raw_max_tat_date AS TIMESTAMP)), 1000000) AS STRING),
              6,
              '0'
            ))
          )
        END
      ) = '00:00:00'
      THEN raw_max_tat_date + INTERVAL '13' HOURS
      ELSE raw_max_tat_date
    END AS adjusted_max_tat_date,
    CASE
      WHEN CONCAT(
        DATE_FORMAT(CAST(raw_min_tat_date AS TIMESTAMP), 'HH:mm:ss'),
        CASE
          WHEN PMOD(UNIX_MICROS(CAST(raw_min_tat_date AS TIMESTAMP)), 1000000) = 0
          THEN ''
          ELSE CONCAT(
            '.',
            TRIM(TRAILING '0' FROM LPAD(
              CAST(PMOD(UNIX_MICROS(CAST(raw_min_tat_date AS TIMESTAMP)), 1000000) AS STRING),
              6,
              '0'
            ))
          )
        END
      ) = '00:00:00'
      THEN raw_min_tat_date + INTERVAL '13' HOURS
      ELSE raw_min_tat_date
    END AS adjusted_min_tat_date
  FROM tat_date
)
SELECT
  am.application_id,
  am.application_number,
  am.policy_number,
  am.policy_issuance_date,
  fa.raw_max_tat_date,
  fa.adjusted_min_tat_date,
  ROUND(
    CASE
      WHEN (
        UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(fa.adjusted_min_tat_date AS TIMESTAMP))
      ) / 1000000 < 0
      THEN (
        UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(am.create_datetime_src AS TIMESTAMP))
      ) / 1000000 / 60
      ELSE (
        UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(fa.adjusted_min_tat_date AS TIMESTAMP))
      ) / 1000000 / 60
    END,
    2
  ) AS tat_in_mins,
  ROUND(
    CASE
      WHEN (
        UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(fa.adjusted_min_tat_date AS TIMESTAMP))
      ) / 1000000 < 0
      THEN (
        UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(am.create_datetime_src AS TIMESTAMP))
      ) / 1000000 / 86400
      ELSE (
        UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(fa.adjusted_min_tat_date AS TIMESTAMP))
      ) / 1000000 / 86400
    END,
    2
  ) AS tat_in_days,
  CASE
    WHEN (
      UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(fa.adjusted_min_tat_date AS TIMESTAMP))
    ) / 1000000 / 60 <= 1440
    THEN '1 day'
    WHEN (
      UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(fa.adjusted_min_tat_date AS TIMESTAMP))
    ) / 1000000 / 60 > 1440
    AND (
      UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(fa.adjusted_min_tat_date AS TIMESTAMP))
    ) / 1000000 / 60 <= 7200
    THEN '2-5 days'
    WHEN (
      UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(fa.adjusted_min_tat_date AS TIMESTAMP))
    ) / 1000000 / 60 > 7200
    AND (
      UNIX_MICROS(CAST(fa.adjusted_max_tat_date AS TIMESTAMP)) - UNIX_MICROS(CAST(fa.adjusted_min_tat_date AS TIMESTAMP))
    ) / 1000000 / 60 <= 14400
    THEN '6-10 days'
    ELSE 'Greater than 10 days'
  END AS tat_bucket,
  am.total_touch AS touch_bucket,
  am.create_datetime_src,
  am.upd_datetime_src,
  am.replicationdatetime,
  am.port_flag,
  am.agent_code,
  am.level1_stp_nstp,
  am.level2_stp_nstp,
  am.level3_stp_nstp,
  am.channel_name,
  am.sub_channel_name,
  am.business_type,
  am.business_model,
  am.is_master_policy,
  am.source_application,
  am.net_premium,
  am.gross_premium,
  am.product_name,
  am.tat_tranaction_date
FROM adjusted_tat AS fa
LEFT JOIN `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}` AS am
  ON am.policy_number = fa.policy_number
"""), ['application_id', 'application_number', 'policy_number', 'policy_issuance_date', 'max_tat_date', 'min_tat_date', 'tat_in_mins', 'tat_in_days', 'tat_backet', 'touch_bucket', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'port_flag', 'agent_code', 'level1_stp_nstp', 'level2_stp_nstp', 'level3_stp_nstp', 'channel_name', 'sub_channel_name', 'business_type', 'business_model', 'is_master_policy', 'source_application', 'net_premium', 'gross_premium', 'product_name', 'tat_tranaction_date'])
    df_row6 = talend_schema(df_row6, [('application_id', 'String'), ('application_number', 'String'), ('policy_number', 'String'), ('policy_issuance_date', 'Date'), ('max_tat_date', 'Date'), ('min_tat_date', 'Date'), ('tat_in_mins', 'BigDecimal'), ('tat_in_days', 'BigDecimal'), ('tat_backet', 'String'), ('touch_bucket', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('port_flag', 'String'), ('agent_code', 'String'), ('level1_stp_nstp', 'String'), ('level2_stp_nstp', 'String'), ('level3_stp_nstp', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('business_type', 'String'), ('business_model', 'String'), ('is_master_policy', 'String'), ('source_application', 'String'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal'), ('product_name', 'String'), ('tat_tranaction_date', 'Date')])
    # --- tPostgresqlOutput tDBOutput_3 (operations_tat)
    _t = f"nivabupa_{env}_operations_catalog.nivabupa_operations_curated.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row6.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("policy_number").alias("policy_number"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("max_tat_date").alias("max_tat_date"), F.col("min_tat_date").alias("min_tat_date"), F.col("tat_in_mins").alias("tat_in_mins"), F.col("tat_in_days").alias("tat_in_days"), F.col("tat_backet").alias("tat_backet"), F.col("touch_bucket").alias("touch_bucket"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("port_flag").alias("port_flag"), F.col("agent_code").alias("agent_code"), F.col("level1_stp_nstp").alias("level1_stp_nstp"), F.col("level2_stp_nstp").alias("level2_stp_nstp"), F.col("level3_stp_nstp").alias("level3_stp_nstp"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("business_type").alias("business_type"), F.col("business_model").alias("business_model"), F.col("is_master_policy").alias("is_master_policy"), F.col("source_application").alias("source_application"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("product_name").alias("product_name"), F.col("tat_tranaction_date").alias("tat_tranaction_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    # COMPONENT_OK -> tDBInput_7 is deactivated
    sj_tJava_6()  # SUBJOB_OK tJava_4 -> tJava_6

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (control_input)
    # tPostgresqlInput tDBInput_7 is deactivated in Talend
    # --- tJavaRow tJavaRow_1
    # tJavaRow tJavaRow_1 is deactivated in Talend
    pass
    # COMPONENT_OK -> tJava_5 is deactivated

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    # tJava tJava_5 is deactivated in Talend
    pass
    # COMPONENT_OK -> tFixedFlowInput_1 is deactivated

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    # tPostgresqlOutput tDBOutput_2 is deactivated in Talend
    # --- tFixedFlowInput tFixedFlowInput_1
    # tFixedFlowInput tFixedFlowInput_1 is deactivated in Talend
    pass

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tJava_8()  # COMPONENT_OK tJava_6 -> tJava_8
    sj_tJava_7()  # SUBJOB_OK tJava_6 -> tJava_7

def sj_tPostjob_2():
    """Talend subjob starting at tPostjob_2."""
    globalMap["__current_component"] = 'tPostjob_2'
    # --- tPostjob tPostjob_2
    # tPostjob tPostjob_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_2 -> tDBClose_1

def sj_tDBClose_1():
    """Talend subjob starting at tDBClose_1."""
    globalMap["__current_component"] = 'tDBClose_1'
    # --- tPostgresqlClose tDBClose_1
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row9.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_7 -> tJava_9

def sj_tDBInput_11():
    """Talend subjob starting at tDBInput_11."""
    globalMap["__current_component"] = 'tDBInput_11'
    # --- tPostgresqlInput tDBInput_1 (policy_issuance_analysis)
    df_row2 = by_position(read_sql(f"""
SELECT
  policy_number,
  earliest_sms_date,
  settlement_datetime
FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.policy_issuance_analysis
"""), ['policy_number', 'earliest_sms_date', 'settlement_datetime'])
    df_row2 = talend_schema(df_row2, [('policy_number', 'String'), ('earliest_sms_date', 'Date'), ('settlement_datetime', 'Date')])
    # --- tPostgresqlInput tDBInput_10 (policy_product)
    # schema cur_sales resolved at translation time from context.sourcedbmainschema
    df_row11 = by_position(read_sql(f"""
SELECT
  policy_number,
  product_name
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product
WHERE
  source_application = 'maximus'
"""), ['policy_number', 'product_name'])
    df_row11 = talend_schema(df_row11, [('policy_number', 'String'), ('product_name', 'String')])
    # --- tPostgresqlInput tDBInput_11 (application_master)
    # schema cur_sales resolved at translation time from context.sourcedbmainschema
    # schema cur_sales resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
WITH main AS (
  SELECT
    application_id,
    policy_number,
    channel_name,
    sub_channel_name,
    business_type,
    business_model,
    is_master_policy,
    source_application,
    net_premium,
    gross_premium,
    policy_issuance_date,
    email_start_dat
  FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master
  WHERE
    business_model = 'B2C'
    AND is_master_policy = 'N'
    AND source_application <> 'INUBE'
    AND CAST(policy_issuance_date AS DATE) >= (
      CURRENT_DATE - CAST('7 months' AS INTERVAL)
    )
), cte AS (
  SELECT
    *
  FROM (
    SELECT
      application_id,
      CAST(application_number AS STRING),
      policy_number,
      policy_issuance_date,
      create_datetime_src,
      application_logged_date,
      app_inward_date,
      customer_signed_date,
      upd_datetime_src,
      replicationdatetime,
      application_form_id,
      port_flag,
      agent_code,
      ROW_NUMBER() OVER (PARTITION BY application_id ORDER BY upd_datetime_src DESC NULLS FIRST) AS rwn
    FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master
  ) AS a
  WHERE
    a.rwn = 1
)
SELECT
  pm.application_id,
  pm.policy_number,
  pm.channel_name,
  pm.sub_channel_name,
  pm.business_type,
  pm.business_model,
  pm.is_master_policy,
  pm.source_application,
  pm.net_premium,
  pm.gross_premium,
  pm.policy_issuance_date,
  pm.email_start_dat,
  cte.application_number,
  cte.create_datetime_src,
  cte.application_logged_date,
  cte.app_inward_date,
  cte.customer_signed_date,
  cte.upd_datetime_src,
  cte.replicationdatetime,
  cte.application_form_id,
  cte.port_flag,
  cte.agent_code
FROM main AS pm
LEFT JOIN cte
  ON cte.application_id = pm.application_id
"""), ['application_id', 'policy_number', 'channel_name', 'sub_channel_name', 'business_type', 'business_model', 'is_master_policy', 'source_application', 'net_premium', 'gross_premium', 'policy_issuance_date', 'email_start_dat', 'application_number', 'create_datetime_src', 'application_logged_date', 'app_inward_date', 'customer_signed_date', 'upd_datetime_src', 'replicationdatetime', 'application_form_id', 'port_flag', 'agent_code'])
    df_row1 = talend_schema(df_row1, [('application_id', 'String'), ('policy_number', 'String'), ('channel_name', 'String'), ('sub_channel_name', 'String'), ('business_type', 'String'), ('business_model', 'String'), ('is_master_policy', 'String'), ('source_application', 'String'), ('net_premium', 'BigDecimal'), ('gross_premium', 'BigDecimal'), ('policy_issuance_date', 'Date'), ('email_start_dat', 'Date'), ('application_number', 'String'), ('create_datetime_src', 'Date'), ('application_logged_date', 'Date'), ('app_inward_date', 'Date'), ('customer_signed_date', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('application_form_id', 'String'), ('port_flag', 'String'), ('agent_code', 'String')])
    # --- tPostgresqlInput tDBInput_4 (financialreceipt)
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    # schema cur_finance resolved at translation time from context.sourcedbmainschema3
    df_row4 = by_position(read_sql(f"""
WITH cte AS (
  SELECT
    *,
    DENSE_RANK() OVER (PARTITION BY application_id ORDER BY tat_tranaction_date NULLS LAST) AS rank_asc
  FROM (
    SELECT
      CASE
        WHEN fr.mode_of_payment = 'Card Swipe' OR fr.mode_of_payment = 'Cash'
        THEN fr.receipt_date
        WHEN fr.mode_of_payment = 'Cheque/DD'
        THEN fr.cheque_date
        ELSE fr.transaction_date
      END AS tat_tranaction_date,
      frd.application_id,
      frd.application_no
    FROM `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceipt AS fr
    JOIN `nivabupa_{env}_finance_catalog`.nivabupa_finance_curated.financialreceiptdetails AS frd
      ON frd.receipt_id = fr.receipt_id
  ) AS b
)
/* application_no, */
SELECT
  application_id,
  tat_tranaction_date
FROM cte
WHERE
  rank_asc = 1
"""), ['application_id', 'tat_tranaction_date'])
    df_row4 = talend_schema(df_row4, [('application_id', 'String'), ('tat_tranaction_date', 'Date')])
    # --- tPostgresqlInput tDBInput_5 (application_workflow)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_row5 = by_position(read_sql(f"""
WITH cte AS (
  SELECT
    application_form_id,
    SUM(work_item_auto_manaul) AS work_item_auto_manaul
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow
  WHERE
    source_application IN ('WDMS-Remarks', 'WDMS-Exception')
    AND work_item_auto_manaul IS NOT NULL
    AND /* wrok_item_entry_date::date>='2024-04-01' */ CAST(wrok_item_entry_date AS DATE) >= (
      CURRENT_DATE - CAST('7 months' AS INTERVAL)
    )
  /* (case when extract('month' from current_date-1)<=3 then concat((extract('year' from current_date-1)-1)::text,'-04-01')::date else concat((extract('year' from current_date-1))::text,'-04-01')::date end) */
  GROUP BY
    application_form_id
)
SELECT
  application_form_id,
  work_item_auto_manaul,
  CASE
    WHEN work_item_auto_manaul = 0
    THEN '0 Touch'
    WHEN work_item_auto_manaul = 1
    THEN '1 Touch'
    WHEN work_item_auto_manaul > 1
    THEN 'Greater than 1 Touch'
  END AS total_touch
FROM cte
"""), ['application_form_id', 'work_item_auto_manaul', 'total_touch'])
    df_row5 = talend_schema(df_row5, [('application_form_id', 'String'), ('work_item_auto_manaul', 'Integer'), ('total_touch', 'String')])
    # --- tPostgresqlInput tDBInput_8 (application_workflow)
    # schema cur_operations resolved at translation time from context.targetdbmainschema
    df_row8 = by_position(read_sql(f"""
WITH cte /* (case when extract('month' from current_date-1)<=3 then concat((extract('year' from current_date-1)-1)::text,'-04-01')::date else concat((extract('year' from current_date-1))::text,'-04-01')::date end) */ AS (
  SELECT
    application_form_id,
    level1_stp_nstp,
    level2_stp_nstp,
    level3_stp_nstp,
    ROW_NUMBER() OVER (PARTITION BY application_form_id ORDER BY upd_datetime_src DESC NULLS FIRST) AS rwn
  FROM `nivabupa_{env}_operations_catalog`.nivabupa_operations_curated.application_workflow
  /* application_workflow_test_temp_2025_04_04 */
  WHERE
    source_application = 'HUMS-Underwriting'
    AND /* wrok_item_entry_date::date>='2024-04-01' */ CAST(wrok_item_entry_date AS DATE) >= (
      CURRENT_DATE - CAST('7 months' AS INTERVAL)
    )
)
SELECT
  application_form_id,
  COALESCE(level1_stp_nstp, 'STP') AS level1_stp_nstp,
  COALESCE(level2_stp_nstp, 'STP') AS level2_stp_nstp,
  COALESCE(level3_stp_nstp, 'PCVC-No') AS level3_stp_nstp
FROM cte
"""), ['application_form_id', 'level1_stp_nstp', 'level2_stp_nstp', 'level3_stp_nstp'])
    df_row8 = talend_schema(df_row8, [('application_form_id', 'String'), ('level1_stp_nstp', 'String'), ('level2_stp_nstp', 'String'), ('level3_stp_nstp', 'String')])
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _lk = df_row4.alias('row4')
    _lk = dedupe_lookup(_lk, ['application_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_id")).eqNullSafe(F.col("row4.application_id")), 'left')
    _lk = df_row5.alias('row5')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_form_id")).eqNullSafe(F.col("row5.application_form_id")), 'left')
    _lk = df_row8.alias('row8')
    _lk = dedupe_lookup(_lk, ['application_form_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.application_form_id")).eqNullSafe(F.col("row8.application_form_id")), 'left')
    _lk = df_row11.alias('row11')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_number")).eqNullSafe(F.col("row11.policy_number")), 'left')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.policy_number")).eqNullSafe(F.col("row2.policy_number")), 'left')
    df_out1 = _m.select(
    F.col("row1.application_id").alias('application_id'),
    F.col("row1.application_number").alias('application_number'),
    F.col("row1.policy_number").alias('policy_number'),
    F.when(ISNULL(F.col("row2.settlement_datetime")), F.col("row1.policy_issuance_date")).otherwise(F.col("row2.settlement_datetime")).alias('policy_issuance_date'),
    F.col("row1.email_start_dat").alias('email_start_dat'),
    F.col("row2.earliest_sms_date").alias('sms_sent_date'),
    F.col("row4.tat_tranaction_date").alias('tat_tranaction_date'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.application_logged_date").alias('application_logged_date'),
    F.col("row1.app_inward_date").alias('app_inward_date'),
    F.col("row1.customer_signed_date").alias('customer_signed_date'),
    F.col("row5.work_item_auto_manaul").alias('work_item_auto_manaul'),
    F.when(ISNULL(F.col("row5.total_touch")), F.lit('0 Touch')).otherwise(F.col("row5.total_touch")).alias('total_touch'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.col("row1.port_flag").alias('port_flag'),
    F.col("row1.agent_code").alias('agent_code'),
    F.when(ISNULL(F.col("row8.level1_stp_nstp")), F.lit('STP')).otherwise(F.col("row8.level1_stp_nstp")).alias('level1_stp_nstp'),
    F.when(ISNULL(F.col("row8.level2_stp_nstp")), F.lit('STP')).otherwise(F.col("row8.level2_stp_nstp")).alias('level2_stp_nstp'),
    F.when(ISNULL(F.col("row8.level3_stp_nstp")), F.lit('PCVC-No')).otherwise(F.col("row8.level3_stp_nstp")).alias('level3_stp_nstp'),
    F.col("row1.channel_name").alias('channel_name'),
    F.col("row1.sub_channel_name").alias('sub_channel_name'),
    F.col("row1.business_type").alias('business_type'),
    F.col("row1.business_model").alias('business_model'),
    F.col("row1.is_master_policy").alias('is_master_policy'),
    F.col("row1.source_application").alias('source_application'),
    F.col("row1.net_premium").alias('net_premium'),
    F.col("row1.gross_premium").alias('gross_premium'),
    F.col("row11.product_name").alias('product_name'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_1 (operations_tat_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("application_id").alias("application_id"), F.col("application_number").alias("application_number"), F.col("policy_number").alias("policy_number"), F.col("policy_issuance_date").alias("policy_issuance_date"), F.col("email_start_dat").alias("email_start_dat"), F.col("sms_sent_date").alias("sms_sent_date"), F.col("tat_tranaction_date").alias("tat_tranaction_date"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("application_logged_date").alias("application_logged_date"), F.col("app_inward_date").alias("app_inward_date"), F.col("customer_signed_date").alias("customer_signed_date"), F.col("work_item_auto_manaul").alias("work_item_auto_manaul"), F.col("total_touch").alias("total_touch"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("port_flag").alias("port_flag"), F.col("agent_code").alias("agent_code"), F.col("level1_stp_nstp").alias("level1_stp_nstp"), F.col("level2_stp_nstp").alias("level2_stp_nstp"), F.col("level3_stp_nstp").alias("level3_stp_nstp"), F.col("channel_name").alias("channel_name"), F.col("sub_channel_name").alias("sub_channel_name"), F.col("business_type").alias("business_type"), F.col("business_model").alias("business_model"), F.col("is_master_policy").alias("is_master_policy"), F.col("source_application").alias("source_application"), F.col("net_premium").alias("net_premium"), F.col("gross_premium").alias("gross_premium"), F.col("product_name").alias("product_name"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    sj_tDBInput_6()  # SUBJOB_OK tDBInput_11 -> tDBInput_6

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row12 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_3_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row12.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (application_workflow_sms)
    # tPostgresqlInput tDBInput_3 is deactivated in Talend
    pass

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (application_workflow_Email)
    # tPostgresqlInput tDBInput_2 is deactivated in Talend
    pass

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_3_NB_LINE_UPDATED')

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_11()  # COMPONENT_OK tJava_8 -> tDBInput_11
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_1

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_3

def sj_tDie_1():
    """Talend subjob starting at tDie_1."""
    globalMap["__current_component"] = 'tDie_1'
    # --- tDie tDie_1
    tDie('the end is near', 4)

def sj_tDie_2():
    """Talend subjob starting at tDie_2."""
    globalMap["__current_component"] = 'tDie_2'
    # --- tDie tDie_2
    tDie('the end is near', 4)


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, ):
        try:
            _sj()
        except Exception as _exc:
            _failed.append(_exc)
    sj_tPostjob_2()
    if _failed:
        raise _failed[0]


run_job(main)
