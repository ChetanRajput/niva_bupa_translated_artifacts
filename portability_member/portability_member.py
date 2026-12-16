# Databricks notebook source
# Translated from Talend job portability_member 0.5 (portability_member/process/portability_member_0.5.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'portability_member'
CONTEXT_TYPES = {'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'last_load_date': 'String',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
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
 'max_rejection_id': 'Integer',
 'rejected_count': 'Integer',
 'rejection_reason': 'String',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'rejected_records_table': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': '',
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'last_load_date': '',
 'load_from_date': '01-01-1900 00:00',
 'source_system': 'WDMS',
 'source_table_name': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'WDMS',
 'sourcedbserver': '172.23.119.185',
 'startdateload': '',
 'starttime': None,
 'table_name': '',
 'target_table_name': 'portability_member',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': '',
 'config_file_path': '"/home/nivanewbi/context_portability_member.csv"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'incremental_end_datetime': '',
 'hist_table_name': 'portability_member_hist'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tJava_2():
    """Talend subjob starting at tJava_2."""
    globalMap["__current_component"] = 'tJava_2'
    # --- tJava tJava_2
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_2 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_2 -> tJava_14
        sj_tJava_14()
    sj_tJava_5()  # SUBJOB_OK tJava_2 -> tJava_5

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row3 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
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
    # --- tPostgresqlOutput tDBOutput_2
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_4
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_8
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    # --- tJavaRow tJavaRow_1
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
    # --- tSendMail tSendMail_1
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_13()  # SUBJOB_OK tJava_3 -> tJava_13

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row4 = by_position(read_sql(f"""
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
    df_row4 = talend_schema(df_row4, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row4.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row4 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
            context.incrementalload = True
        else:
            context.last_load_date = None
            context.incrementalload = False
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_4()  # COMPONENT_OK tJavaRow_2 -> tJava_4

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_5 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_1 -> tDBRow_1

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_4 -> tFixedFlowInput_3

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_6 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row9.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'INSERT_OR_UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_2
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_7 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_10()  # COMPONENT_OK tPrejob_1 -> tJava_10

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = False
    context.source_table_name = 'W_NB_Portability_Insured_Details'
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_1()  # COMPONENT_OK tJava_10 -> tDBConnection_1
    sj_tJava_3()  # SUBJOB_OK tJava_10 -> tJava_3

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

def sj_tDBConnection_1():
    """Talend subjob starting at tDBConnection_1."""
    globalMap["__current_component"] = 'tDBConnection_1'
    try:
        # --- tPostgresqlConnection tDBConnection_1 (postgre_stg)
        # tPostgresqlConnection tDBConnection_1: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_11()  # COMPONENT_ERROR tDBConnection_1 -> tJava_11
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_1 -> tDBConnection_3

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    try:
        # --- tPostgresqlConnection tDBConnection_3 (postgre_ods)
        # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_12()  # COMPONENT_ERROR tDBConnection_3 -> tJava_12
        raise
    sj_tDBConnection_4()  # SUBJOB_OK tDBConnection_3 -> tDBConnection_4

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.sourcedbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_11 -> tSendMail_2

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_2()  # SUBJOB_OK tSendMail_2 -> tDie_2

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_3()  # COMPONENT_OK tJava_12 -> tSendMail_3

def sj_tSendMail_3():
    """Talend subjob starting at tSendMail_3."""
    globalMap["__current_component"] = 'tSendMail_3'
    # --- tSendMail tSendMail_3
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)
    sj_tDie_1()  # SUBJOB_OK tSendMail_3 -> tDie_1

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (W_NB_Portability_Insured_Details)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
SELECT
  `W_NB_AppID`,
  `W_NB_WIName`,
  `W_NB_FirstName`,
  `W_NB_MiddleName`,
  `W_NB_LastName`,
  `W_NB_Gender`,
  `W_NB_DOB_PI_DATE`,
  `W_NB_No_yr_coverage`,
  `W_NB_Sum_insured1`,
  `W_NB_Portability_Insured_Id`,
  `W_NB_Portability_Id`,
  `W_NB_chk_ported`,
  `W_NB_Create_DATETIME`,
  `W_NB_Update_DATETIME`,
  `REPLICATIONDATETIME`
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Portability_Insured_Details
"""), ['W_NB_AppID', 'W_NB_WIName', 'W_NB_FirstName', 'W_NB_MiddleName', 'W_NB_LastName', 'W_NB_Gender', 'W_NB_DOB_PI_DATE', 'W_NB_No_yr_coverage', 'W_NB_Sum_insured1', 'W_NB_Portability_Insured_Id', 'W_NB_Portability_Id', 'W_NB_chk_ported', 'W_NB_Create_DATETIME', 'W_NB_Update_DATETIME', 'REPLICATIONDATETIME'])
    df_row1 = talend_schema(df_row1, [('W_NB_AppID', 'String'), ('W_NB_WIName', 'String'), ('W_NB_FirstName', 'String'), ('W_NB_MiddleName', 'String'), ('W_NB_LastName', 'String'), ('W_NB_Gender', 'String'), ('W_NB_DOB_PI_DATE', 'Date'), ('W_NB_No_yr_coverage', 'Integer'), ('W_NB_Sum_insured1', 'String'), ('W_NB_Portability_Insured_Id', 'Integer'), ('W_NB_Portability_Id', 'Integer'), ('W_NB_chk_ported', 'String'), ('W_NB_Create_DATETIME', 'Date'), ('W_NB_Update_DATETIME', 'Date'), ('REPLICATIONDATETIME', 'Date')])
    df_row1 = java_trim(df_row1, ['W_NB_AppID', 'W_NB_WIName', 'W_NB_FirstName', 'W_NB_MiddleName', 'W_NB_LastName', 'W_NB_Gender', 'W_NB_Sum_insured1', 'W_NB_chk_ported'])  # Talend trims these on read
    # --- tMap tMap_1
    _m = df_row1.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row1')
    _m = _m.withColumn("__var_winame_flg", F.when(ISNULL(F.col("row1.W_NB_WIName")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_firstname_flg", F.when(ISNULL(F.col("row1.W_NB_FirstName")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_portability_insuredid_flg", F.when(ISNULL(F.col("row1.W_NB_Portability_Insured_Id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_portability_id_flg", F.when(ISNULL(F.col("row1.W_NB_Portability_Id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_dob_flg", isDate(F.coalesce(F.date_format(F.col("row1.W_NB_DOB_PI_DATE"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_winame_msg", F.when((F.col("__var_winame_flg") == F.lit(False)), F.lit('W_NB_WIName')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_firstname_msg", F.when((F.col("__var_firstname_flg") == F.lit(False)), F.lit('W_NB_FirstName')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_portability_insuredid_msg", F.when((F.col("__var_portability_insuredid_flg") == F.lit(False)), F.lit('W_NB_Portability_Insured_Id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_portability_id_msg", F.when((F.col("__var_portability_id_flg") == F.lit(False)), F.lit('W_NB_Portability_Id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_dob_msg", F.when((F.col("__var_dob_flg") == F.lit(False)), F.lit('W_NB_DOB_PI_DATE')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((F.col("__var_dob_flg") == F.lit(True)) & (F.col("__var_firstname_flg") == F.lit(True))) & (F.col("__var_portability_id_flg") == F.lit(True))) & (F.col("__var_portability_insuredid_flg") == F.lit(True))) & (F.col("__var_winame_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_dob_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_firstname_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_firstname_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_portability_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_portability_id_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_portability_insuredid_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_portability_insuredid_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_winame_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_winame_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & F.col("__var_rejection_reason").contains(F.lit('invalid format'))), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_dob_msg"))), F.when((F.col("__var_firstname_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_firstname_msg")))), F.when((F.col("__var_portability_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_portability_id_msg")))), F.when((F.col("__var_portability_insuredid_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_portability_insuredid_msg")))), F.when((F.col("__var_winame_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_winame_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_out1_validate_records = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row1.W_NB_AppID").alias('application_id'),
    F.col("row1.W_NB_WIName").alias('application_form_id'),
    F.col("row1.W_NB_FirstName").alias('first_name'),
    F.col("row1.W_NB_MiddleName").alias('middle_name'),
    F.col("row1.W_NB_LastName").alias('last_name'),
    F.col("row1.W_NB_Gender").alias('gender'),
    F.col("row1.W_NB_DOB_PI_DATE").alias('date_of_birth'),
    F.col("row1.W_NB_No_yr_coverage").alias('policy_term'),
    F.col("row1.W_NB_Sum_insured1").alias('individual_sum_insured'),
    F.col("row1.W_NB_Portability_Insured_Id").alias('portability_insured_id'),
    F.col("row1.W_NB_Portability_Id").alias('portabilityid'),
    F.col("row1.W_NB_chk_ported").alias('ported_check'),
    F.col("row1.W_NB_Create_DATETIME").alias('create_date'),
    F.col("row1.W_NB_Update_DATETIME").alias('upd_date'),
    F.col("row1.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.lit('WDMS').alias('source_application'),
    F.lit(None).alias('partner_fls_name'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    df_madatory_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("row1.W_NB_Portability_Insured_Id").alias('W_NB_Portability_Insured_Id'),
    F.col("row1.W_NB_WIName").alias('W_NB_WIName'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_invalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row1.W_NB_WIName").alias('W_NB_WIName'),
    F.col("row1.W_NB_Portability_Insured_Id").alias('W_NB_Portability_Insured_Id'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row1.W_NB_DOB_PI_DATE").alias('W_NB_DOB_PI_DATE')
)
    # --- tPostgresqlOutput tDBOutput_1 (portability_member)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_out1_validate_records.select(F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("gender").alias("gender"), F.col("date_of_birth").alias("date_of_birth"), F.col("policy_term").alias("policy_term"), F.col("individual_sum_insured").alias("individual_sum_insured"), F.col("portability_insured_id").alias("portability_insured_id"), F.col("portabilityid").alias("portabilityid"), F.col("ported_check").alias("ported_check"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_application").alias("source_application"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT', keys=['application_form_id', 'portability_insured_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_madatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('W_NB_Portability_Insured_Id', 'W_NB_Portability_Insured_Id', True), ('W_NB_WIName', 'W_NB_WIName', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_out1 = _m.select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('portability_member_datavalidation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_3 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_out1.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row8 = write_json_field(df_invalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('W_NB_WIName', 'W_NB_WIName', True), ('W_NB_Portability_Insured_Id', 'W_NB_Portability_Insured_Id', False), ('W_NB_DOB_PI_DATE', 'W_NB_DOB_PI_DATE', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_copyOfout1_0 = _m.select(
    F.col("row8.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row8.source_field").alias('source_field'),
    F.col("row8.root").alias('rejected_record'),
    F.col("row8.rejection_reason").alias('rejection_reason'),
    F.lit('portability_member_datavalidation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_9 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout1_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tJava_13():
    """Talend subjob starting at tJava_13."""
    globalMap["__current_component"] = 'tJava_13'
    # --- tJava tJava_13
    pass  # Talend placeholder code
    sj_tDBInput_5()  # COMPONENT_OK tJava_13 -> tDBInput_5
    sj_tJava_2()  # SUBJOB_OK tJava_13 -> tJava_2

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (log_db)
    df_row12 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(rejection_id), 0) AS max_id
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.rejected_records
"""), ['max_id'])
    df_row12 = talend_schema(df_row12, [('max_id', 'Integer')])
    # --- tJavaRow tJavaRow_4 (max_rejection_id)
    _rows_out = []
    for _r in df_row12.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row12 = _r.asDict()
        output_row = {}
        context.max_rejection_id = input_row['max_id']
        print(jstr(jconcat('max_rejection_id :', context.max_rejection_id)))
        _rows_out.append(tuple(output_row.get(c) for c in ['max_id']))

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_9 -> tDBInput_3
    sj_tJava_1()  # SUBJOB_OK tJava_9 -> tJava_1

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (portability_member)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`upd_date`) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
"""), ['last_load_date'])
    df_row7 = talend_schema(df_row7, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row7.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row7 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = '1900-01-01 00:00:00'
        print(jstr(jconcat('last_load_date: ', context.last_load_date)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (W_NB_Portability_Insured_Details)
    # schema WDMS resolved at translation time from context.sourcedbmainschema
    df_row11 = by_position(read_sql(f"""
SELECT
  `W_NB_AppID`,
  `W_NB_WIName`,
  `W_NB_FirstName`,
  `W_NB_MiddleName`,
  `W_NB_LastName`,
  `W_NB_Gender`,
  `W_NB_DOB_PI_DATE`,
  `W_NB_No_yr_coverage`,
  `W_NB_Sum_insured1`,
  `W_NB_Portability_Insured_Id`,
  `W_NB_Portability_Id`,
  `W_NB_chk_ported`,
  `W_NB_Create_DATETIME`,
  `W_NB_Update_DATETIME`,
  `REPLICATIONDATETIME`
FROM `nivabupa_{env}_wdms_catalog`.nivabupa_wdms_raw.W_NB_Portability_Insured_Details
WHERE
  (
    `W_NB_Update_DATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['W_NB_AppID', 'W_NB_WIName', 'W_NB_FirstName', 'W_NB_MiddleName', 'W_NB_LastName', 'W_NB_Gender', 'W_NB_DOB_PI_DATE', 'W_NB_No_yr_coverage', 'W_NB_Sum_insured1', 'W_NB_Portability_Insured_Id', 'W_NB_Portability_Id', 'W_NB_chk_ported', 'W_NB_Create_DATETIME', 'W_NB_Update_DATETIME', 'REPLICATIONDATETIME'])
    df_row11 = talend_schema(df_row11, [('W_NB_AppID', 'String'), ('W_NB_WIName', 'String'), ('W_NB_FirstName', 'String'), ('W_NB_MiddleName', 'String'), ('W_NB_LastName', 'String'), ('W_NB_Gender', 'String'), ('W_NB_DOB_PI_DATE', 'Date'), ('W_NB_No_yr_coverage', 'Integer'), ('W_NB_Sum_insured1', 'String'), ('W_NB_Portability_Insured_Id', 'Integer'), ('W_NB_Portability_Id', 'Integer'), ('W_NB_chk_ported', 'String'), ('W_NB_Create_DATETIME', 'Date'), ('W_NB_Update_DATETIME', 'Date'), ('REPLICATIONDATETIME', 'Date')])
    df_row11 = java_trim(df_row11, ['W_NB_AppID', 'W_NB_WIName', 'W_NB_FirstName', 'W_NB_MiddleName', 'W_NB_LastName', 'W_NB_Gender', 'W_NB_Sum_insured1', 'W_NB_chk_ported'])  # Talend trims these on read
    # --- tMap tMap_5
    _m = df_row11.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row11')
    _m = _m.withColumn("__var_winame_flg", F.when(ISNULL(F.col("row11.W_NB_WIName")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_firstname_flg", F.when(ISNULL(F.col("row11.W_NB_FirstName")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_portability_insuredid_flg", F.when(ISNULL(F.col("row11.W_NB_Portability_Insured_Id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_portability_id_flg", F.when(ISNULL(F.col("row11.W_NB_Portability_Id")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_dob_flg", isDate(F.coalesce(F.date_format(F.col("row11.W_NB_DOB_PI_DATE"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_winame_msg", F.when((F.col("__var_winame_flg") == F.lit(False)), F.lit('W_NB_WIName')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_firstname_msg", F.when((F.col("__var_firstname_flg") == F.lit(False)), F.lit('W_NB_FirstName')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_portability_insuredid_msg", F.when((F.col("__var_portability_insuredid_flg") == F.lit(False)), F.lit('W_NB_Portability_Insured_Id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_portability_id_msg", F.when((F.col("__var_portability_id_flg") == F.lit(False)), F.lit('W_NB_Portability_Id')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_dob_msg", F.when((F.col("__var_dob_flg") == F.lit(False)), F.lit('W_NB_DOB_PI_DATE')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((((F.col("__var_dob_flg") == F.lit(True)) & (F.col("__var_firstname_flg") == F.lit(True))) & (F.col("__var_portability_id_flg") == F.lit(True))) & (F.col("__var_portability_insuredid_flg") == F.lit(True))) & (F.col("__var_winame_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_dob_msg"), F.lit(' invalid format')), F.lit(' ; '))), F.when((F.col("__var_firstname_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_firstname_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_portability_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_portability_id_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_portability_insuredid_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_portability_insuredid_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_winame_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_winame_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & F.col("__var_rejection_reason").contains(F.lit('invalid format'))), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(concat_java(F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_dob_msg"))), F.when((F.col("__var_firstname_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_firstname_msg")))), F.when((F.col("__var_portability_id_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_portability_id_msg")))), F.when((F.col("__var_portability_insuredid_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_portability_insuredid_msg")))), F.when((F.col("__var_winame_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_winame_msg")))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    df_copyOfout1_validate_records = _m.filter((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row11.W_NB_AppID").alias('application_id'),
    F.col("row11.W_NB_WIName").alias('application_form_id'),
    F.col("row11.W_NB_FirstName").alias('first_name'),
    F.col("row11.W_NB_MiddleName").alias('middle_name'),
    F.col("row11.W_NB_LastName").alias('last_name'),
    F.col("row11.W_NB_Gender").alias('gender'),
    F.col("row11.W_NB_DOB_PI_DATE").alias('date_of_birth'),
    F.col("row11.W_NB_No_yr_coverage").alias('policy_term'),
    F.col("row11.W_NB_Sum_insured1").alias('individual_sum_insured'),
    F.col("row11.W_NB_Portability_Insured_Id").alias('portability_insured_id'),
    F.col("row11.W_NB_Portability_Id").alias('portabilityid'),
    F.col("row11.W_NB_chk_ported").alias('ported_check'),
    F.col("row11.W_NB_Create_DATETIME").alias('create_date'),
    F.col("row11.W_NB_Update_DATETIME").alias('upd_date'),
    F.col("row11.REPLICATIONDATETIME").alias('replicationdatetime'),
    F.lit('WDMS').alias('source_application'),
    F.lit(None).alias('partner_fls_name'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    df_copyOfmadatory_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("row11.W_NB_Portability_Insured_Id").alias('W_NB_Portability_Insured_Id'),
    F.col("row11.W_NB_WIName").alias('W_NB_WIName'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_copyOfinvalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("row11.W_NB_WIName").alias('W_NB_WIName'),
    F.col("row11.W_NB_Portability_Insured_Id").alias('W_NB_Portability_Insured_Id'),
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row11.W_NB_DOB_PI_DATE").alias('W_NB_DOB_PI_DATE')
)
    # --- tPostgresqlOutput tDBOutput_10 (portability_member)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_validate_records.select(F.col("application_id").alias("application_id"), F.col("application_form_id").alias("application_form_id"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("gender").alias("gender"), F.col("date_of_birth").alias("date_of_birth"), F.col("policy_term").alias("policy_term"), F.col("individual_sum_insured").alias("individual_sum_insured"), F.col("portability_insured_id").alias("portability_insured_id"), F.col("portabilityid").alias("portabilityid"), F.col("ported_check").alias("ported_check"), F.col("create_date").alias("create_date"), F.col("upd_date").alias("upd_date"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("source_application").alias("source_application"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'INSERT_OR_UPDATE', keys=['application_form_id', 'portability_insured_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_3
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row13 = write_json_field(df_copyOfmadatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('W_NB_Portability_Insured_Id', 'W_NB_Portability_Insured_Id', True), ('W_NB_WIName', 'W_NB_WIName', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_6
    _m = df_row13.alias('row13')
    df_copyOfout1_1 = _m.select(
    F.col("row13.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row13.source_field").alias('source_field'),
    F.col("row13.root").alias('rejected_record'),
    F.col("row13.rejection_reason").alias('rejection_reason'),
    F.lit('portability_member_datavalidation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_11 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout1_1.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_4
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row14 = write_json_field(df_copyOfinvalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('W_NB_WIName', 'W_NB_WIName', True), ('W_NB_Portability_Insured_Id', 'W_NB_Portability_Insured_Id', False), ('W_NB_DOB_PI_DATE', 'W_NB_DOB_PI_DATE', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_7
    _m = df_row14.alias('row14')
    df_copyOfcopyOfout1_0 = _m.select(
    F.col("row14.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row14.source_field").alias('source_field'),
    F.col("row14.root").alias('rejected_record'),
    F.col("row14.rejection_reason").alias('rejection_reason'),
    F.lit('portability_member_datavalidation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_12 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfout1_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_14 -> tDBInput_4
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_14 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_10_NB_LINE_UPDATED')

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (portability_member_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  application_id,
  application_form_id,
  first_name,
  middle_name,
  last_name,
  gender,
  date_of_birth,
  policy_term,
  floater_sum_insured,
  individual_sum_insured,
  portability_insured_id,
  portabilityid,
  ported_check,
  create_date,
  upd_date,
  replicationdatetime,
  source_application,
  partner_fls_name,
  deletion_status,
  creation_date_and_time,
  last_updated_date_and_time
)
SELECT
  application_id,
  application_form_id,
  first_name,
  middle_name,
  last_name,
  gender,
  date_of_birth,
  policy_term,
  floater_sum_insured,
  individual_sum_insured,
  portability_insured_id,
  portabilityid,
  ported_check,
  create_date,
  upd_date,
  replicationdatetime,
  source_application,
  partner_fls_name,
  deletion_status,
  creation_date_and_time,
  last_updated_date_and_time
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}'
""")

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
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
