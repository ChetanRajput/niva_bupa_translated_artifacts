# Databricks notebook source
# Translated from Talend job claims_preauth_event_dates_phoenix 0.5 (claims_preauth_event_dates/process/claims_preauth_event_dates_phoenix_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_preauth_event_dates_phoenix'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'starttime': 'Date',
 'incrementalload': 'Boolean',
 'fullload': 'Boolean',
 'enddateload': 'String',
 'startdateload': 'String',
 'fromemail': 'String',
 'toemail': 'String',
 'javaurl': 'String',
 'dbusername': 'String',
 'dbdriver': 'String',
 'dbclass': 'String',
 'targetdbusername': 'String',
 'targetjavaurl': 'String',
 'targetdbserver': 'String',
 'targetdbport': 'String',
 'targetdbdatabase': 'String',
 'targetdbmainschema': 'String',
 'targetdblogschema': 'String',
 'secretkey': 'String',
 'saltkey': 'String',
 'dbserver': 'String',
 'dbport': 'String',
 'dbdatabase': 'String',
 'dbschema': 'String',
 'dbservicename': 'String',
 'tmp_start_dt': 'Date',
 'tmp_end_dt': 'Date',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'last_load_date': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbport': 'String',
 'sourcedbserver': 'String',
 'sourcedbusername': 'String',
 'sourcejavaurl': 'String',
 'backsize': 'Integer',
 'out': 'String',
 'max_rejection_id': 'Integer',
 'rejected_count': 'Integer',
 'rejection_reason': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'sourcedbmainschema3': 'String',
 'targetdbmainschema2': 'String',
 'sourcedbmainschema4': 'String',
 'targetdbmainschema_source': 'String',
 'target_table_hist_name': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'config_file_path': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'starttime': None,
 'incrementalload': None,
 'fullload': None,
 'enddateload': None,
 'startdateload': None,
 'fromemail': 'talend-uat@nivabupa.com',
 'toemail': 'sunbeam.support1@nivabupa.com;Consultant.JohnGeorge@nivabupa.com;ashish.jain2@nivabupa.com;Nitu.Kumari4@nivabupa.com;Shikha.Jain@nivabupa.com;consultant.sudhakarchavan@nivabupa.com;consultant.surajvishwakarma@nivabupa.com;consultant.hedyatullah@nivabupa.com;consultant.akashdevendragawande@nivabupa.com;consultant.abhisheksrivastava@nivabupa.com;consultant.kishornamdeokalaskar@nivabupa.com;',
 'javaurl': None,
 'dbusername': None,
 'dbdriver': None,
 'dbclass': None,
 'targetdbusername': '@@REDACTED@@',
 'targetjavaurl': 'jdbc:postgresql://172.23.119.186:5432/postgres?',
 'targetdbserver': '172.23.119.186',
 'targetdbport': '5432',
 'targetdbdatabase': 'postgres',
 'targetdbmainschema': 'cur_claims',
 'targetdblogschema': 'log_db',
 'secretkey': None,
 'saltkey': None,
 'dbserver': None,
 'dbport': None,
 'dbdatabase': None,
 'dbschema': None,
 'dbservicename': None,
 'tmp_start_dt': None,
 'tmp_end_dt': None,
 'load_from_date': '1900-01-01 00:00:00',
 'source_system': 'MAXIMUS',
 'source_table_name': 'CA_PREAUTH_EPISODE',
 'table_name': None,
 'target_table_name': 'claims_preauth_event_dates',
 'context_file_path': None,
 'last_load_date': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbport': '5432',
 'sourcedbserver': '172.23.119.185',
 'sourcedbusername': '@@REDACTED@@',
 'sourcejavaurl': 'jdbc:postgresql://172.23.119.185:5432/postgres?',
 'backsize': None,
 'out': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': None,
 'source_system2': 'PHOENIX',
 'sourcedbmainschema2': 'PHOENIX',
 'endtime': None,
 'sourcedbmainschema3': None,
 'targetdbmainschema2': None,
 'sourcedbmainschema4': None,
 'targetdbmainschema_source': None,
 'target_table_hist_name': None,
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'config_file_path': None}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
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
    globalMap['tDBOutput_7_NB_LINE_INSERTED'] = int('0')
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

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_4 -> tJava_6

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tJava_7()  # COMPONENT_OK tJava_6 -> tJava_7
    sj_tJava_8()  # SUBJOB_OK tJava_6 -> tJava_8

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_1()  # COMPONENT_OK tPostjob_1 -> tDBClose_1

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_8 -> tFixedFlowInput_2
    sj_tJava_11()  # SUBJOB_OK tJava_8 -> tJava_11

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_1
    _m = df_row3.alias('row3')
    df_copyOfout1 = _m.select(
    F.col("row3.moment").alias('moment'),
    F.col("row3.pid").alias('pid'),
    F.col("row3.root_pid").alias('root_pid'),
    F.col("row3.father_pid").alias('father_pid'),
    F.col("row3.project").alias('project'),
    F.col("row3.job").alias('job'),
    F.col("row3.context").alias('context'),
    F.col("row3.priority").alias('priority'),
    F.col("row3.type").alias('type'),
    F.col("row3.origin").alias('origin'),
    F.col("row3.message").alias('message'),
    F.col("row3.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row3.moment").alias('moment'),
    F.col("row3.job").alias('job_name'),
    F.col("row3.message").alias('message'),
    F.col("row3.root_pid").alias('root_pid')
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
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tJavaRow tJavaRow_2
    row3 = single_row(df_row3)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row3['message']
        job_name = row3['job']
        error_time = row3['moment']
        root_pid = row3['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_8_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v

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

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_1 (PREAUTH_DASHBOARD_FINAL)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row2 = by_position(read_sql(f"""
SELECT
  `PREAUTH_ID` AS preauth_id,
  `DECHARGE_RECEIVED_DATE` AS discharge_start_date
FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.PREAUTH_DASHBOARD_FINAL
"""), ['preauth_id', 'discharge_start_date'])
    df_row2 = talend_schema(df_row2, [('preauth_id', 'String'), ('discharge_start_date', 'Date')])
    # --- tPostgresqlInput tDBInput_3 (CA_PREAUTH_EPISODE)
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    # schema PHOENIX resolved at translation time from context.sourcedbmainschema2
    df_row1 = by_position(read_sql(f"""
SELECT
  CAST(PREAUTH_ID AS STRING) AS preauth_id,
  CASE WHEN FI_PREAUTH_ID IS NULL THEN 'No' ELSE 'Yes' END AS fi_triggered,
  MIN(Initial_first_response_date) AS initial_first_response_date,
  MAX(Initial_last_doc_received_date) AS initial_last_doc_received_date,
  MIN(Initial_query_date) AS initial_query_date,
  MIN(initial_decision_date) AS initial_decision_date,
  MIN(initial_start_date) AS initial_start_date,
  MAX(initial_decision_date) AS initial_latest_decision_date,
  MAX(discharge_last_doc_received_date) AS discharge_last_doc_received_date,
  MAX(discharge_query_date) AS discharge_query_date,
  MAX(discharge_start_date) AS discharge_start_date,
  MIN(discharge_decision_date) AS discharge_decision_date,
  MAX(replicationdatetime_ca_preauth_episode) AS replicationdatetime_ca_preauth_episode,
  MAX(replicationdatetime_ca_event) AS replicationdatetime_ca_event
FROM (
  SELECT
    epis.`PREAUTH_ID` AS PREAUTH_ID,
    epis.`REPLICATIONDATETIME` AS replicationdatetime_ca_preauth_episode,
    even.`REPLICATIONDATETIME` AS replicationdatetime_ca_event,
    CASE
      WHEN epis.`STATUS` LIKE '%C%'
      THEN 'Attached to claim'
      WHEN (
        epis.`STATUS` LIKE '%A%' OR epis.`STATUS` LIKE '%P%'
      )
      THEN 'Approved'
      WHEN epis.`STATUS` LIKE '%R%'
      THEN 'Rejected'
      WHEN epis.`STATUS` LIKE '%K%'
      THEN 'Cancelled'
      WHEN epis.`STATUS` LIKE '%H%'
      THEN 'Pending'
      WHEN epis.`STATUS` LIKE '%D%'
      THEN 'Duplicate'
      WHEN epis.`STATUS` LIKE '%W%'
      THEN 'WIP'
    END AS STATUS,
    CASE
      WHEN WI.`WORK_TYPE_ID` = 2
      AND (
        EVEN.`DETAILS` = 'Preauthorisation Request Approved'
        OR even.`DETAILS` = 'Preauthorisation Request Not Approved'
        OR even.`DETAILS` = 'Pre-authorisation pended due to Others'
      )
      THEN even.`CRT_DATE`
    END AS Initial_first_response_date,
    CASE
      WHEN WI.`WORK_TYPE_ID` = 2
      AND (
        even.`DETAILS` = 'Acknowledgment of Receipt Letter'
      )
      THEN even.`CRT_DATE`
    END AS Initial_last_doc_received_date,
    CASE
      WHEN WI.`WORK_TYPE_ID` = 2
      AND (
        EVEN.`DETAILS` = 'Pre-authorization Request pended for Others'
        OR even.`DETAILS` = 'Preauthorisation Request Not Approved(Pending)'
      )
      THEN even.`CRT_DATE`
    END AS Initial_query_date,
    CASE
      WHEN WI.`WORK_TYPE_ID` = 2
      AND (
        EVEN.`DETAILS` = 'Preauthorisation Request Approved'
        OR even.`DETAILS` = 'Preauthorisation Request Not Approved'
      )
      THEN even.`CRT_DATE`
    END AS initial_decision_date,
    CASE
      WHEN WI.`WORK_TYPE_ID` = 2
      AND (
        EVEN.`SUMMARY` LIKE 'New Work Item %Created.'
        OR EVEN.`SUMMARY` LIKE 'Work Item % opened.'
      )
      THEN even.`CRT_DATE`
    END AS initial_start_date,
    CASE
      WHEN WI.`WORK_TYPE_ID` = 10
      AND (
        even.`DETAILS` = 'Acknowledgment of Receipt Letter'
      )
      AND EPIS.`PREAUTH_EPISODE_ID` = `PREAUTH_EPISODE_ID_MAX`
      THEN even.`CRT_DATE`
    END AS discharge_last_doc_received_date,
    CASE
      WHEN WI.`WORK_TYPE_ID` = 10
      AND (
        EVEN.`DETAILS` = 'Pre-authorization Request pended for Others'
        OR even.`DETAILS` = 'Preauthorisation Request Not Approved(Pending)'
      )
      THEN even.`CRT_DATE`
    END AS discharge_query_date,
    CASE
      WHEN WI.`WORK_TYPE_ID` = 10
      AND (
        EVEN.`SUMMARY` LIKE 'New Work Item % Created.'
        OR EVEN.`SUMMARY` LIKE 'Work Item % opened.'
      )
      THEN even.`CRT_DATE`
    END AS discharge_start_date,
    CASE
      WHEN WI.`WORK_TYPE_ID` = 10
      AND (
        EVEN.`DETAILS` = 'Preauthorisation Request Approved'
        OR even.`DETAILS` = 'Preauthorisation Request Not Approved'
      )
      AND EPIS.`PREAUTH_EPISODE_ID` = `PREAUTH_EPISODE_ID_MAX`
      THEN even.`CRT_DATE`
    END AS discharge_decision_date,
    FI.`PREAUTH_ID` AS FI_PREAUTH_ID
  FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.`{context.source_table_name}` AS epis
  JOIN (
    SELECT
      MAX(`PREAUTH_EPISODE_ID`) AS `PREAUTH_EPISODE_ID_MAX`,
      `PREAUTH_ID`
    FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.`{context.source_table_name}`
    GROUP BY
      `PREAUTH_ID`
  ) AS EPIS1
    ON EPIS1.`PREAUTH_ID` = EPIS.`PREAUTH_ID`
  JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CA_PREAUTH_EPISODE_WORK_ITEM AS PEWI
    ON epis.`PREAUTH_EPISODE_ID` = pewi.`PREAUTH_EPISODE_ID`
  JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CA_WORK_ITEM AS WI
    ON WI.`WORK_ITEM_ID` = PEWI.`WORK_ITEM_ID`
  JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CA_WORK_ITEM_EVENT AS WIEV
    ON wiev.`WORK_ITEM_ID` = pewi.`WORK_ITEM_ID`
  JOIN `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.CA_EVENT AS even
    ON EVEN.`EVENT_ID` = WIEV.`EVENT_ID`
  LEFT JOIN (
    SELECT DISTINCT
      `PREAUTH_ID`
    FROM `nivabupa_{env}_phoenix_catalog`.nivabupa_phoenix_raw.FI_FRA_IND_DETAIL
  ) AS FI
    ON FI.`PREAUTH_ID` = CAST(epis.`PREAUTH_ID` AS STRING)
  WHERE
    WI.`WORK_TYPE_ID` IN (10, 2)
    AND (
      EVEN.`DETAILS` IN (
        'Preauthorisation Request Approved',
        'Preauthorisation Request Not Approved',
        'Pre-authorization Request pended for Others',
        'Acknowledgment of Receipt Letter',
        'Pre-authorization Request pended for Others',
        'Pre-authorisation pended due to Others',
        'Preauthorisation Request Not Approved(Pending)',
        'New Work Item'
      )
      OR EVEN.`SUMMARY` LIKE 'New Work Item % Created.'
      OR EVEN.`SUMMARY` LIKE 'Work Item % opened.'
    )
) AS a
GROUP BY
  PREAUTH_ID,
  CASE WHEN FI_PREAUTH_ID IS NULL THEN 'No' ELSE 'Yes' END
"""), ['preauth_id', 'fi_triggered', 'initial_first_response_date', 'initial_last_doc_received_date', 'initial_query_date', 'initial_decision_date', 'initial_start_date', 'initial_latest_decision_date', 'discharge_last_doc_received_date', 'discharge_query_date', 'discharge_start_date', 'discharge_decision_date', 'replicationdatetime_ca_preauth_episode', 'replicationdatetime_ca_event'])
    df_row1 = talend_schema(df_row1, [('preauth_id', 'String'), ('fi_triggered', 'String'), ('initial_first_response_date', 'Date'), ('initial_last_doc_received_date', 'Date'), ('initial_query_date', 'Date'), ('initial_decision_date', 'Date'), ('initial_start_date', 'Date'), ('initial_latest_decision_date', 'Date'), ('discharge_last_doc_received_date', 'Date'), ('discharge_query_date', 'Date'), ('discharge_start_date', 'Date'), ('discharge_decision_date', 'Date'), ('replicationdatetime_ca_preauth_episode', 'Date'), ('replicationdatetime_ca_event', 'Date')])
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    _lk = df_row2.alias('row2')
    _lk = dedupe_lookup(_lk, ['preauth_id'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row1.preauth_id")).eqNullSafe(F.col("row2.preauth_id")), 'left')
    df_main_flow = _m.select(
    F.lit('no').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(context.source_system2).alias('source_application'),
    F.col("row1.preauth_id").alias('preauth_id'),
    F.col("row1.fi_triggered").alias('fi_triggered'),
    F.col("row1.initial_first_response_date").alias('initial_first_response_date'),
    F.col("row1.initial_last_doc_received_date").alias('initial_last_doc_received_date'),
    F.col("row1.initial_query_date").alias('initial_query_date'),
    F.col("row1.initial_decision_date").alias('initial_decision_date'),
    F.col("row1.initial_start_date").alias('initial_start_date'),
    F.col("row1.initial_latest_decision_date").alias('initial_latest_decision_date'),
    F.col("row1.discharge_last_doc_received_date").alias('discharge_last_doc_received_date'),
    F.col("row1.discharge_query_date").alias('discharge_query_date'),
    F.col("row2.discharge_start_date").alias('discharge_start_date'),
    F.col("row1.discharge_decision_date").alias('discharge_decision_date'),
    F.col("row1.replicationdatetime_ca_preauth_episode").alias('replicationdatetime_ca_preauth_episode'),
    F.col("row1.replicationdatetime_ca_event").alias('replicationdatetime_ca_event')
)
    # --- tPostgresqlOutput tDBOutput_7 (claims_preauth_event_dates)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_main_flow.select(F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("source_application").alias("source_application"), F.col("preauth_id").alias("preauth_id"), F.col("fi_triggered").alias("fi_triggered"), F.col("initial_first_response_date").alias("initial_first_response_date"), F.col("initial_last_doc_received_date").alias("initial_last_doc_received_date"), F.col("initial_query_date").alias("initial_query_date"), F.col("initial_decision_date").alias("initial_decision_date"), F.col("initial_start_date").alias("initial_start_date"), F.col("initial_latest_decision_date").alias("initial_latest_decision_date"), F.col("discharge_last_doc_received_date").alias("discharge_last_doc_received_date"), F.col("discharge_query_date").alias("discharge_query_date"), F.col("discharge_start_date").alias("discharge_start_date"), F.col("discharge_decision_date").alias("discharge_decision_date"), F.col("replicationdatetime_ca_preauth_episode").alias("replicationdatetime_ca_preauth_episode"), F.col("replicationdatetime_ca_event").alias("replicationdatetime_ca_event")), _t, 'INSERT', keys=['preauth_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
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
