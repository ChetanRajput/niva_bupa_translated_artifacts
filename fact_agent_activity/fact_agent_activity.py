# Databricks notebook source
# Translated from Talend job fact_agent_activity 0.3 (fact_agent_activity/process/fact_agent_activity_0.3.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'fact_agent_activity'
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
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': None,
 'endtime': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'fullload': None,
 'incrementalload': None,
 'load_from_date': None,
 'source_system': 'cur_presales',
 'source_system2': None,
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'cur_presales',
 'sourcedbmainschema2': None,
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.186',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'startdateload': None,
 'starttime': None,
 'table_name': None,
 'target_table_name': 'fact_agent_activity',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'dwh_presales',
 'targetdbport': '5432',
 'targetdbserver': '172.23.119.186',
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'last_load_date': None,
 'max_rejection_id': None,
 'rejection_reason': None,
 'rejected_count': None,
 'config_file_path': '"/home/nivanewbi/context_fact_agent_activity.csv"'}  # non-secret values from the Talend context file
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
    context.source_table_name = 'agent_activity_master'
    sj_tDBConnection_1()  # COMPONENT_OK tJava_1 -> tDBConnection_1
    sj_tFixedFlowInput_1()  # SUBJOB_OK tJava_1 -> tFixedFlowInput_1

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (ods_cur_presales)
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

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (ods_dwh_presales)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_3()  # COMPONENT_ERROR tDBConnection_2 -> tJava_3
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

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

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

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
    # --- tPostgresqlClose tDBClose_1 (ods_cur_presales)
    # tPostgresqlClose tDBClose_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # SUBJOB_OK tDBClose_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (ods_dwh_presales)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status_prod"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # COMPONENT_OK -> tJava_7 is deactivated
    sj_tJava_4()  # SUBJOB_OK tFixedFlowInput_1 -> tJava_4

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tJava_6()  # COMPONENT_OK tJava_4 -> tJava_6
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (agent_activity_master)
    # schema cur_presales resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  *,
  CASE
    WHEN `attempts` = 0
    THEN 0
    ELSE CAST(`connected_calls` * 1.0 / `attempts` AS DECIMAL(13, 4))
  END AS `contactability`,
  CASE
    WHEN `attempts` = 0
    THEN 0
    ELSE CAST(`total_call_duration` * 1.0 / `attempts` AS DECIMAL(13, 4))
  END AS `avg_call_duration`,
  CASE
    WHEN `connected_calls` = 0
    THEN 0
    ELSE CAST(`total_talk_time` * 1.0 / `connected_calls` AS DECIMAL(13, 4))
  END AS `avg_talk_time`
FROM (
  SELECT
    CAST(`lead_created_date` AS DATE) AS `lead_created_date`,
    CAST(`create_datetime_src` AS DATE) AS `create_datetime_src`,
    `meeting_schedule_status`,
    `meeting_type`,
    `bank_name`,
    COALESCE(SUM(CAST(`call_duration` AS INT)), 0) AS `total_call_duration`,
    COALESCE(SUM(CAST(`talk_time` AS INT)), 0) AS `total_talk_time`,
    `lead_status`,
    `lead_status_type`,
    CAST(`agent_called_date_time` AS DATE) AS `agent_called_date_time`,
    `calling_status`,
    `disposition`,
    `calling_team_id`,
    `calling_team_name`,
    `source_application`,
    COALESCE(COUNT(`meeting_schedule_id`), 0) AS `attempts`,
    COALESCE(
      COUNT(DISTINCT CASE WHEN CAST(`talk_time` AS INT) > 0 THEN `meeting_schedule_id` END),
      0
    ) AS `connected_calls`,
    `rnk` AS `attempt_rank`,
    `lead_id`,
    `employee_code`
  FROM (
    SELECT
      `lead_id`,
      `lead_created_date`,
      `create_datetime_src`,
      `meeting_schedule_status`,
      `meeting_type`,
      `bank_name`,
      `call_duration`,
      `talk_time`,
      `lead_status`,
      `lead_status_type`,
      `agent_called_date_time`,
      `calling_status`,
      `disposition`,
      `calling_team_id`,
      `calling_team_name`,
      `source_application`,
      `meeting_schedule_id`,
      DENSE_RANK() OVER (PARTITION BY `lead_id` ORDER BY `create_datetime_src` ASC NULLS LAST) AS `rnk`,
      `employee_code`
    FROM `nivabupa_{env}_presales_catalog`.nivabupa_presales_curated.agent_activity_master
    WHERE
      `source_application` = 'Gods Eye call data'
      AND /* and \"lead_id\"='51' */ `upd_datetime_src` >= DATE_TRUNC('MONTH', CURRENT_TIMESTAMP()) - INTERVAL '7' MONTHS
  ) AS ab
  GROUP BY
    CAST(`lead_created_date` AS DATE),
    CAST(`create_datetime_src` AS DATE),
    `meeting_schedule_status`,
    `meeting_type`,
    `bank_name`,
    `lead_status`,
    `lead_status_type`,
    CAST(`agent_called_date_time` AS DATE),
    `calling_status`,
    `disposition`,
    `calling_team_id`,
    `calling_team_name`,
    `source_application`,
    `rnk`,
    `lead_id`,
    `employee_code`
) AS pq
"""), ['lead_created_date', 'create_datetime_src', 'meeting_schedule_status', 'meeting_type', 'bank_name', 'total_call_duration', 'total_talk_time', 'lead_status', 'lead_status_type', 'agent_called_date_time', 'calling_status', 'disposition', 'calling_team_id', 'calling_team_name', 'source_application', 'attempts', 'connected_calls', 'attempt_rank', 'lead_id', 'employee_code', 'contactability', 'avg_call_duration', 'avg_talk_time'])
    df_row1 = talend_schema(df_row1, [('lead_created_date', 'Date'), ('create_datetime_src', 'Date'), ('meeting_schedule_status', 'String'), ('meeting_type', 'String'), ('bank_name', 'String'), ('total_call_duration', 'Long'), ('total_talk_time', 'Long'), ('lead_status', 'String'), ('lead_status_type', 'String'), ('agent_called_date_time', 'Date'), ('calling_status', 'String'), ('disposition', 'String'), ('calling_team_id', 'Integer'), ('calling_team_name', 'String'), ('source_application', 'String'), ('attempts', 'Long'), ('connected_calls', 'Long'), ('attempt_rank', 'Integer'), ('lead_id', 'Integer'), ('employee_code', 'String'), ('contactability', 'BigDecimal'), ('avg_call_duration', 'BigDecimal'), ('avg_talk_time', 'BigDecimal')])
    globalMap["tDBInput_1_NB_LINE"] = df_row1.count()
    # --- tMap tMap_1
    _m = df_row1.alias('row1')
    _m = _m.withColumn("__var_lead_created_date_flg", F.when(ISNULL(F.col("row1.lead_created_date")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_total_call_duraction", F.when(ISNULL(F.col("row1.total_call_duration")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_total_talk_time_flg", F.when(ISNULL(F.col("row1.total_talk_time")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_lead_created_date_msg", F.when((F.col("__var_lead_created_date_flg") == F.lit(False)), F.lit('lead_created_date')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_total_call_duration_msg", F.when((F.col("__var_total_call_duraction") == F.lit(False)), F.lit('total_call_duration')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_total_talk_time_msg", F.when((F.col("__var_total_talk_time_flg") == F.lit(False)), F.lit('total_talk_time')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((F.col("__var_lead_created_date_flg") == F.lit(True)) & (F.col("__var_total_call_duraction") == F.lit(True))) & (F.col("__var_total_talk_time_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(F.when((F.col("__var_total_call_duration_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_total_call_duration_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_lead_created_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_lead_created_date_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_total_talk_time_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.col("__var_total_talk_time_msg"), F.lit(' is null')))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(F.when((F.col("__var_total_call_duration_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_total_call_duration_msg")), F.when((F.col("__var_lead_created_date_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_lead_created_date_msg")))), F.when((F.col("__var_total_talk_time_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_total_talk_time_msg")))))
    _m = _m.withColumn("__var_rejection_id", _stub("Eec698c7122"))
    df_out1 = _m.select(
    F.col("row1.lead_created_date").alias('lead_created_date'),
    F.col("row1.create_datetime_src").alias('create_date_src'),
    F.col("row1.meeting_schedule_status").alias('meeting_schedule_status'),
    F.col("row1.meeting_type").alias('meeting_type'),
    F.col("row1.bank_name").alias('bank_name'),
    F.col("row1.lead_status").alias('lead_status'),
    F.col("row1.lead_status_type").alias('lead_status_type'),
    F.col("row1.disposition").alias('disposition'),
    F.col("row1.calling_status").alias('calling_status'),
    F.col("row1.calling_team_name").alias('calling_team_name'),
    F.col("row1.source_application").alias('source_application'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.calling_team_id").alias('calling_team_id'),
    F.col("row1.attempts").alias('attempts'),
    F.col("row1.connected_calls").alias('connected_calls'),
    F.col("row1.contactability").alias('contactability'),
    F.col("row1.avg_call_duration").alias('avg_call_duration'),
    F.col("row1.avg_talk_time").alias('avg_talk_time'),
    F.col("row1.agent_called_date_time").alias('agent_called_date'),
    F.col("row1.total_call_duration").alias('total_call_duration'),
    F.col("row1.total_talk_time").alias('total_talk_time'),
    F.col("row1.attempt_rank").alias('attempt_rank'),
    F.col("row1.lead_id").alias('lead_id'),
    F.col("row1.employee_code").alias('employee_code')
)
    # --- tPostgresqlOutput tDBOutput_7 (fact_agent_activity)
    _t = f"nivabupa_{env}_dwh_presales_catalog.nivabupa_dwh_presales_raw.{context.target_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("lead_created_date").alias("lead_created_date"), F.col("create_date_src").alias("create_date_src"), F.col("meeting_schedule_status").alias("meeting_schedule_status"), F.col("meeting_type").alias("meeting_type"), F.col("bank_name").alias("bank_name"), F.col("lead_status").alias("lead_status"), F.col("lead_status_type").alias("lead_status_type"), F.col("disposition").alias("disposition"), F.col("calling_status").alias("calling_status"), F.col("calling_team_name").alias("calling_team_name"), F.col("source_application").alias("source_application"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("calling_team_id").alias("calling_team_id"), F.col("attempts").alias("attempts"), F.col("connected_calls").alias("connected_calls"), F.col("contactability").alias("contactability"), F.col("avg_call_duration").alias("avg_call_duration"), F.col("avg_talk_time").alias("avg_talk_time"), F.col("agent_called_date").alias("agent_called_date"), F.col("total_call_duration").alias("total_call_duration"), F.col("total_talk_time").alias("total_talk_time"), F.col("attempt_rank").alias("attempt_rank"), F.col("lead_id").alias("lead_id"), F.col("employee_code").alias("employee_code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status_prod"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row2 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
    _m = df_row2.alias('row2')
    df_out10 = _m.select(
    F.col("row2.moment").alias('moment'),
    F.col("row2.pid").alias('pid'),
    F.col("row2.root_pid").alias('root_pid'),
    F.col("row2.father_pid").alias('father_pid'),
    F.col("row2.project").alias('project'),
    F.col("row2.job").alias('job'),
    F.col("row2.context").alias('context'),
    F.col("row2.priority").alias('priority'),
    F.col("row2.type").alias('type'),
    F.col("row2.origin").alias('origin'),
    F.col("row2.message").alias('message'),
    F.col("row2.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row2.moment").alias('moment'),
    F.col("row2.job").alias('job_name'),
    F.col("row2.message").alias('message'),
    F.col("row2.root_pid").alias('root_pid')
)
    df_out = _m.select(
    F.lit(jobName).alias('job_name'),
    F.lit(context.source_table_name).alias('table_name'),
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
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_3
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.error_logs"
    _res = write_delta(df_out10.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.control_prod"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.ods_data_load_status_prod"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tJavaRow tJavaRow_1
    row2 = single_row(df_row2)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row2['message']
        job_name = row2['job']
        error_time = row2['moment']
        root_pid = row2['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_6 -> tDBInput_1
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    # tJava tJava_7 is deactivated in Talend
    pass
    # COMPONENT_OK -> tDBInput_2 is deactivated

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (log_db)
    # tPostgresqlInput tDBInput_2 is deactivated in Talend
    # --- tJavaRow tJavaRow_2 (max_rejection_id)
    # tJavaRow tJavaRow_2 is deactivated in Talend
    pass

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    # tJava tJava_8 is deactivated in Talend
    pass
    # RUN_IF -> tDBInput_3 is deactivated

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (log_db)
    # tPostgresqlInput tDBInput_3 is deactivated in Talend
    # --- tJavaRow tJavaRow_3
    # tJavaRow tJavaRow_3 is deactivated in Talend
    pass
    # SUBJOB_OK -> tSendMail_4 is deactivated

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    # tSendMail tSendMail_4 is deactivated in Talend
    pass

def sj_tWriteJSONField_1():
    """Talend subjob starting at tWriteJSONField_1."""
    globalMap["__current_component"] = 'tWriteJSONField_1'
    # --- tPostgresqlOutput tDBOutput_6 (mandatory_rejected_records)
    # tPostgresqlOutput tDBOutput_6 is deactivated in Talend
    # --- tMap tMap_3
    # tMap tMap_3 is deactivated in Talend
    # --- tWriteJSONField tWriteJSONField_1
    # tWriteJSONField tWriteJSONField_1 is deactivated in Talend
    pass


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
