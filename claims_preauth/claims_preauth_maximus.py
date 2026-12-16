# Databricks notebook source
# Translated from Talend job claims_preauth_maximus 1.4 (claims_preauth/process/claims_preauth_maximus_1.4.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'claims_preauth_maximus'
CONTEXT_TYPES = {'context_file_path': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'last_load_date': 'String',
 'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbserver': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'last_load_date2': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'config_file_path': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'context_file_path': None,
 'dayscount': None,
 'enddateload': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'startdateload': None,
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_claims',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'last_load_date': None,
 'load_from_date': '1/1/1900 0:00',
 'source_system': 'MAXIMUS',
 'source_table_name': None,
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'MAXIMUS',
 'sourcedbserver': '172.23.119.185',
 'table_name': None,
 'target_table_name': 'claims_preauth',
 'last_load_date2': None,
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'config_file_path': '"/home/nivanewbi/context_claims_preauth.csv"',
 'incremental_end_datetime': None,
 'hist_table_name': 'claims_preauth_hist'}  # non-secret values from the Talend context file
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
    context.source_table_name = 'CA_PREAUTH'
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

def sj_tSendMail_1():
    """Talend subjob starting at tSendMail_1."""
    globalMap["__current_component"] = 'tSendMail_1'
    # --- tSendMail tSendMail_1
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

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
    sj_tDBInput_1()  # COMPONENT_OK tJava_4 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_4 -> tJava_5

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_5 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_5 -> tJava_6

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_1 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row8 = by_position(read_sql(f"""
SELECT
  MAX(last_load_date) AS last_load_date
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
WHERE
  `job_name` = '{jobName}'
  AND `status` = 'success' /* select cast('2024-08-23 00:00:00.000' as timestamp) as last_load_date */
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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_6 -> tJava_7
        sj_tJava_7()
    if context.incrementalload:  # RunIf tJava_6 -> tJava_11
        sj_tJava_11()
    sj_tJava_8()  # SUBJOB_OK tJava_6 -> tJava_8

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_7 -> tDBInput_4
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_1

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_6()  # COMPONENT_OK tJava_8 -> tDBInput_6
    sj_tJava_9()  # SUBJOB_OK tJava_8 -> tJava_9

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
    # --- tPostgresqlOutput tDBOutput_3 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row11.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_2 -> tDBRow_1

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_10 -> tFixedFlowInput_3

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (claims_preauth)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  COALESCE(MAX(`replicationdatetime`), '1900-01-01 00:00:00') AS last_load_date2
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.claims_preauth
WHERE
  `source_application` = 'MAXIMUS'
"""), ['last_load_date2'])
    df_row9 = talend_schema(df_row9, [('last_load_date2', 'Date')])
    # --- tJavaRow tJavaRow_2
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date2'] is not None):
            context.last_load_date2 = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date2'])
        print(jstr(jconcat('last_load_date2: ', context.last_load_date2)))
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date2']))

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row13 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row13.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_2_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row17 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
    _m = df_row17.alias('row17')
    df_copyOfcopyOfout1 = _m.select(
    F.col("row17.moment").alias('moment'),
    F.col("row17.pid").alias('pid'),
    F.col("row17.root_pid").alias('root_pid'),
    F.col("row17.father_pid").alias('father_pid'),
    F.col("row17.project").alias('project'),
    F.col("row17.job").alias('job'),
    F.col("row17.context").alias('context'),
    F.col("row17.priority").alias('priority'),
    F.col("row17.type").alias('type'),
    F.col("row17.origin").alias('origin'),
    F.col("row17.message").alias('message'),
    F.col("row17.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row17.moment").alias('moment'),
    F.col("row17.job").alias('job_name'),
    F.col("row17.message").alias('message'),
    F.col("row17.root_pid").alias('root_pid')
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
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_copyOfcopyOfout1.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tJavaRow tJavaRow_3
    row17 = single_row(df_row17)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row17['message']
        job_name = row17['job']
        error_time = row17['moment']
        root_pid = row17['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row18 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row18.collect():  # Talend sends one mail per incoming row
        row18 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_11 -> tDBInput_2
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_11 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_7_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_7_NB_LINE_UPDATED')

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (CA_PREAUTH)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  CP.`PROV_CODE`,
  CP.`PREAUTH_ID`,
  CP.`PATIENT_NO`,
  CP.`ADMISSION_VISIT_DATE`,
  CPE1.`LOS`,
  CP.`ADD_COPAY_BED_TYPE`,
  CONCAT(
    COALESCE(CPE1.`CONT_NO`, ''),
    COALESCE(CPE1.`CONT_YYMM`, ''),
    COALESCE(CPE1.`MBR_NO`, '')
  ) AS `POLICY_NO`,
  CPE1.`LINE_OF_TREATMENT`,
  CPE1.`DISCHARGE_DATE`,
  CPE1.`DIAG_CODE`,
  CPE1.`STATUS`,
  CPEI.`APP_AMT`,
  CP.`CRT_DATE`,
  CP.`UPD_DATE`,
  CP.`REPLICATIONDATETIME`,
  CP.`TD_SURGERY_DATE`,
  CPE1.`EP_FAX_NOTES`,
  CPE1.`EPISODE_ORDER`,
  CPE1.`CRT_DATE` AS `CRT_DATE_CPE1`,
  CPE1.`NON_DISC`,
  CPE1.`UPD_USER`,
  CPE1.`EST_AMT`,
  CPE1.`EST_COST`,
  CPE1.`UPD_DATE` AS `UPD_DATE_EPISODE`,
  CPE1.`CRT_DATE` AS `CRT_DATE_EPISODE`,
  CPE1.`CONT_NO`,
  CPE1.`CONT_YYMM`,
  CPE1.`MBR_NO`,
  CPE1.`DIAG_NOTE` AS diagnosis_note,
  CPE1.`USE_CORP_FLOATER` AS corp_floater_flag,
  WT.`WORK_TYPE_DESC` AS work_type_description,
  cpr.free_form_qtn AS free_form_quotation,
  dd.`EDESC` AS icd_description,
  CPE1.`PROC_CODE` AS procedure_code,
  PTW.`AVAILABLE_SI` AS available_si,
  CPE1.`REPLICATIONDATETIME` AS rep1,
  a.`REPLICATIONDATETIME` AS rep2,
  b.`REPLICATIONDATETIME` AS rep3,
  WT.`REPLICATIONDATETIME` AS rep4,
  PTW.`REPLICATIONDATETIME` AS rep5,
  CPE1.`ACTUAL_ROOM_TYPE` AS actual_room_type,
  CPE1.`PCSCODE1` AS pcscode1,
  CPE1.`PCSCODE2` AS pcscode2
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH AS CP
INNER JOIN (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    `MBR_NO`,
    `LINE_OF_TREATMENT`,
    `DISCHARGE_DATE`,
    `STATUS`,
    `PREAUTH_ID`,
    `PREAUTH_EPISODE_ID`,
    `DIAG_CODE`,
    `EP_FAX_NOTES`,
    `EPISODE_ORDER`,
    `CRT_DATE`,
    `NON_DISC`,
    `UPD_USER`,
    `EST_AMT`,
    `EST_COST`,
    `UPD_DATE`,
    `LOS`,
    `DIAG_NOTE`,
    `USE_CORP_FLOATER`,
    `PROC_CODE`,
    `REPLICATIONDATETIME`,
    `ACTUAL_ROOM_TYPE`,
    `PCSCODE1`,
    `PCSCODE2`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_EPISODE
) AS CPE1
  ON CP.`PREAUTH_ID` = CPE1.`PREAUTH_ID`
LEFT JOIN (
  SELECT
    `PREAUTH_EPISODE_ID`,
    SUM(`APP_AMT`) AS `APP_AMT`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_EPISODE_ITEM
  GROUP BY
    `PREAUTH_EPISODE_ID`
) AS CPEI
  ON CPE1.`PREAUTH_EPISODE_ID` = CPEI.`PREAUTH_EPISODE_ID`
/* where CP.\"PREAUTH_ID\" in ('40','45','51','7') */
/* WHERE CAST(CP.\"CRT_DATE\" AS DATE)<CAST(NOW() AS DATE) */
LEFT JOIN (
  SELECT
    CASE
      WHEN COUNT(`FREE_FORM_QTN`) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          REVERSE(
            ARRAY_SORT(COLLECT_LIST(STRUCT(`CRT_DATE` AS k0, CAST(`FREE_FORM_QTN` AS STRING) AS v)))
          ),
          x -> x.v
        ),
        '//'
      )
    END AS free_form_qtn,
    `PREAUTH_EPISODE_ID`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_PEND_REASON
  GROUP BY
    `PREAUTH_EPISODE_ID`
) AS cpr
  ON cpr.`PREAUTH_EPISODE_ID` = CPE1.`PREAUTH_EPISODE_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_EPISODE_WORK_ITEM AS a
  ON CPE1.`PREAUTH_EPISODE_ID` = a.`PREAUTH_EPISODE_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_WORK_ITEM AS b
  ON a.`WORK_ITEM_ID` = b.`WORK_ITEM_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_WORK_TYPE AS WT
  ON wt.`WORK_TYPE_ID` = b.`WORK_TYPE_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.PR_TRACKER_WRK AS PTW
  ON CP.`PREAUTH_ID` = PTW.`PREAUTH_ID`
LEFT JOIN (
  SELECT
    `DB_DISABILITY`.`DIS_CODE`,
    MAX(`DB_DISABILITY`.`EDESC`) AS `EDESC`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
  GROUP BY
    `DIS_CODE`
) AS dd
  ON dd.`DIS_CODE` = CPE1.`DIAG_CODE`
"""), ['PROV_CODE', 'PREAUTH_ID', 'PATIENT_NO', 'ADMISSION_VISIT_DATE', 'LOS', 'ADD_COPAY_BED_TYPE', 'POLICY_NO', 'LINE_OF_TREATMENT', 'DISCHARGE_DATE', 'DIAG_CODE', 'STATUS', 'APP_AMT', 'CRT_DATE', 'UPD_DATE', 'REPLICATIONDATETIME', 'TD_SURGERY_DATE', 'EP_FAX_NOTES', 'EPISODE_ORDER', 'CRT_DATE_CPE1', 'NON_DISC', 'UPD_USER', 'EST_AMT', 'EST_COST', 'UPD_DATE_EPISODE', 'CRT_DATE_EPISODE', 'CONT_NO', 'CONT_YYMM', 'MBR_NO', 'diagnosis_note', 'corp_floater_flag', 'work_type_description', 'free_form_quotation', 'icd_description', 'procedure_code', 'available_si', 'rep1', 'rep2', 'rep3', 'rep4', 'rep5', 'actual_room_type', 'pcscode1', 'pcscode2'])
    df_row7 = talend_schema(df_row7, [('PROV_CODE', 'String'), ('PREAUTH_ID', 'String'), ('PATIENT_NO', 'String'), ('ADMISSION_VISIT_DATE', 'Date'), ('LOS', 'Integer'), ('ADD_COPAY_BED_TYPE', 'String'), ('POLICY_NO', 'String'), ('LINE_OF_TREATMENT', 'String'), ('DISCHARGE_DATE', 'Date'), ('DIAG_CODE', 'String'), ('STATUS', 'String'), ('APP_AMT', 'BigDecimal'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('REPLICATIONDATETIME', 'Date'), ('TD_SURGERY_DATE', 'Date'), ('EP_FAX_NOTES', 'String'), ('EPISODE_ORDER', 'Integer'), ('CRT_DATE_CPE1', 'Date'), ('NON_DISC', 'String'), ('UPD_USER', 'String'), ('EST_AMT', 'BigDecimal'), ('EST_COST', 'BigDecimal'), ('UPD_DATE_EPISODE', 'Date'), ('CRT_DATE_EPISODE', 'Date'), ('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('MBR_NO', 'String'), ('diagnosis_note', 'String'), ('corp_floater_flag', 'String'), ('work_type_description', 'String'), ('free_form_quotation', 'String'), ('icd_description', 'String'), ('procedure_code', 'String'), ('available_si', 'BigDecimal'), ('rep1', 'Date'), ('rep2', 'Date'), ('rep3', 'Date'), ('rep4', 'Date'), ('rep5', 'Date'), ('actual_room_type', 'String'), ('pcscode1', 'String'), ('pcscode2', 'String')])
    # --- tUniqRow tUniqRow_4
    _uniq, _dups = tUniqRow(df_row7, ['PREAUTH_ID', 'EPISODE_ORDER'], case_sensitive=False)
    df_row12 = _uniq
    # --- tMap tMap_5
    _m = df_row12.alias('row12')
    _m = _m.withColumn("__var_rep", F.timestamp_millis(F.greatest(F.when(F.col("row12.REPLICATIONDATETIME").isNotNull(), F.unix_millis(F.col("row12.REPLICATIONDATETIME"))).otherwise(F.lit(0)), F.greatest(F.when(F.col("row12.rep1").isNotNull(), F.unix_millis(F.col("row12.rep1"))).otherwise(F.lit(0)), F.greatest(F.when(F.col("row12.rep2").isNotNull(), F.unix_millis(F.col("row12.rep2"))).otherwise(F.lit(0)), F.greatest(F.when(F.col("row12.rep3").isNotNull(), F.unix_millis(F.col("row12.rep3"))).otherwise(F.lit(0)), F.greatest(F.when(F.col("row12.rep4").isNotNull(), F.unix_millis(F.col("row12.rep4"))).otherwise(F.lit(0)), F.when(F.col("row12.rep5").isNotNull(), F.unix_millis(F.col("row12.rep5"))).otherwise(F.lit(0)))))))))
    df_copyOfout1_1 = _m.select(
    F.col("row12.PROV_CODE").alias('provider_id'),
    F.col("row12.PREAUTH_ID").alias('preauth_id'),
    F.col("row12.POLICY_NO").alias('policy_no'),
    F.col("row12.PATIENT_NO").alias('patient_id'),
    F.col("row12.LINE_OF_TREATMENT").alias('treatment_type'),
    F.col("row12.ADMISSION_VISIT_DATE").alias('admission_date'),
    F.col("row12.DISCHARGE_DATE").alias('proposed_discharge_date'),
    F.col("row12.LOS").alias('los'),
    F.col("row12.ADD_COPAY_BED_TYPE").alias('room_type'),
    F.col("row12.DIAG_CODE").alias('primary_disease_condition_code_icd'),
    F.col("row12.STATUS").alias('cashless_reimbursement_status'),
    F.col("row12.EST_AMT").alias('preauth_reqeust_amt'),
    F.col("row12.EST_AMT").alias('preauth_discharge_claimed_amt'),
    F.col("row12.EST_COST").alias('preauth_discharge_approved_amt'),
    F.col("row12.CRT_DATE_EPISODE").alias('initial_preauth_request_date'),
    F.col("row12.UPD_DATE_EPISODE").alias('initial_preauth_approval_date'),
    F.col("row12.CRT_DATE_EPISODE").alias('discharge_request_date'),
    F.col("row12.UPD_DATE_EPISODE").alias('discharge_approval_date'),
    F.col("row12.APP_AMT").alias('preauth_approved_amt'),
    F.lit(context.source_system).alias('source_application'),
    F.col("__var_rep").alias('replicationdatetime'),
    getCurrentDate().alias('creation_date_and_time'),
    F.col("row12.CRT_DATE").alias('create_datetime_src'),
    F.col("row12.UPD_DATE").alias('upd_datetime_src'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('no').alias('deletion_status'),
    F.col("row12.EP_FAX_NOTES").alias('ep_fax_notes'),
    F.col("row12.EPISODE_ORDER").alias('episode_order'),
    F.col("row12.CRT_DATE_CPE1").alias('episode_order_create_date'),
    F.col("row12.NON_DISC").alias('non_disclosure'),
    F.col("row12.UPD_USER").alias('episode_order_amended_by'),
    F.col("row12.TD_SURGERY_DATE").alias('surgery_date'),
    F.col("row12.CONT_NO").alias('cont_no'),
    F.col("row12.CONT_YYMM").alias('cont_yymm'),
    F.col("row12.MBR_NO").alias('member_no'),
    F.col("row12.diagnosis_note").alias('diagnosis_note'),
    F.col("row12.corp_floater_flag").alias('corp_floater_flag'),
    F.col("row12.work_type_description").alias('work_type_description'),
    F.col("row12.free_form_quotation").alias('free_form_quotation'),
    F.col("row12.icd_description").alias('icd_description'),
    F.col("row12.procedure_code").alias('procedure_code'),
    F.col("row12.available_si").alias('available_si'),
    F.col("row12.actual_room_type").alias('actual_room_type'),
    F.col("row12.pcscode1").alias('pcscode1'),
    F.col("row12.pcscode2").alias('pcscode2')
)
    # --- tPostgresqlOutput tDBOutput_2 (claims_preauth)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1_1.select(F.col("provider_id").alias("provider_id"), F.col("preauth_id").alias("preauth_id"), F.col("policy_no").alias("policy_no"), F.col("patient_id").alias("patient_id"), F.col("treatment_type").alias("treatment_type"), F.col("admission_date").alias("admission_date"), F.col("proposed_discharge_date").alias("proposed_discharge_date"), F.col("los").alias("los"), F.col("room_type").alias("room_type"), F.col("primary_disease_condition_code_icd").alias("primary_disease_condition_code_icd"), F.col("cashless_reimbursement_status").alias("cashless_reimbursement_status"), F.col("preauth_reqeust_amt").alias("preauth_reqeust_amt"), F.col("preauth_discharge_claimed_amt").alias("preauth_discharge_claimed_amt"), F.col("preauth_discharge_approved_amt").alias("preauth_discharge_approved_amt"), F.col("initial_preauth_request_date").alias("initial_preauth_request_date"), F.col("initial_preauth_approval_date").alias("initial_preauth_approval_date"), F.col("discharge_request_date").alias("discharge_request_date"), F.col("discharge_approval_date").alias("discharge_approval_date"), F.col("preauth_approved_amt").alias("preauth_approved_amt"), F.col("source_application").alias("source_application"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("ep_fax_notes").alias("ep_fax_notes"), F.col("episode_order").alias("episode_order"), F.col("episode_order_create_date").alias("episode_order_create_date"), F.col("non_disclosure").alias("non_disclosure"), F.col("episode_order_amended_by").alias("episode_order_amended_by"), F.col("surgery_date").alias("surgery_date"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("member_no").alias("member_no"), F.col("diagnosis_note").alias("diagnosis_note"), F.col("corp_floater_flag").alias("corp_floater_flag"), F.col("work_type_description").alias("work_type_description"), F.col("free_form_quotation").alias("free_form_quotation"), F.col("icd_description").alias("icd_description"), F.col("procedure_code").alias("procedure_code"), F.col("available_si").alias("available_si"), F.col("actual_room_type").alias("actual_room_type"), F.col("pcscode1").alias("pcscode1"), F.col("pcscode2").alias("pcscode2")), _t, 'INSERT', keys=['preauth_id', 'episode_order'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (CA_PREAUTH)
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    # schema MAXIMUS resolved at translation time from context.sourcedbmainschema
    df_row3 = by_position(read_sql(f"""
SELECT
  CP.`PROV_CODE`,
  CP.`PREAUTH_ID`,
  CP.`PATIENT_NO`,
  CP.`ADMISSION_VISIT_DATE`,
  CPE1.`LOS`,
  CP.`ADD_COPAY_BED_TYPE`,
  CONCAT(
    COALESCE(CPE1.`CONT_NO`, ''),
    COALESCE(CPE1.`CONT_YYMM`, ''),
    COALESCE(CPE1.`MBR_NO`, '')
  ) AS `POLICY_NO`,
  CPE1.`LINE_OF_TREATMENT`,
  CPE1.`DISCHARGE_DATE`,
  CPE1.`DIAG_CODE`,
  CPE1.`STATUS`,
  CPEI.`APP_AMT`,
  CP.`CRT_DATE`,
  CP.`UPD_DATE`,
  CP.`REPLICATIONDATETIME`,
  CP.`TD_SURGERY_DATE`,
  CPE1.`EP_FAX_NOTES`,
  CPE1.`EPISODE_ORDER`,
  CPE1.`CRT_DATE` AS `CRT_DATE_CPE1`,
  CPE1.`NON_DISC`,
  CPE1.`UPD_USER`,
  CPE1.`EST_AMT`,
  CPE1.`EST_COST`,
  CPE1.`UPD_DATE` AS `UPD_DATE_EPISODE`,
  CPE1.`CRT_DATE` AS `CRT_DATE_EPISODE`,
  CPE1.`CONT_NO`,
  CPE1.`CONT_YYMM`,
  CPE1.`MBR_NO`,
  CPE1.`DIAG_NOTE` AS diagnosis_note,
  CPE1.`USE_CORP_FLOATER` AS corp_floater_flag,
  WT.`WORK_TYPE_DESC` AS work_type_description,
  cpr.free_form_qtn AS free_form_quotation,
  dd.`EDESC` AS icd_description,
  CPE1.`PROC_CODE` AS procedure_code,
  PTW.`AVAILABLE_SI` AS available_si,
  CPE1.`REPLICATIONDATETIME` AS rep1,
  a.`REPLICATIONDATETIME` AS rep2,
  b.`REPLICATIONDATETIME` AS rep3,
  WT.`REPLICATIONDATETIME` AS rep4,
  PTW.`REPLICATIONDATETIME` AS rep5,
  CPE1.`ACTUAL_ROOM_TYPE` AS actual_room_type,
  CPE1.`PCSCODE1` AS pcscode1,
  CPE1.`PCSCODE2` AS pcscode2
FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH AS CP
INNER JOIN (
  SELECT
    `CONT_NO`,
    `CONT_YYMM`,
    `MBR_NO`,
    `LINE_OF_TREATMENT`,
    `DISCHARGE_DATE`,
    `STATUS`,
    `PREAUTH_ID`,
    `PREAUTH_EPISODE_ID`,
    `DIAG_CODE`,
    `EP_FAX_NOTES`,
    `EPISODE_ORDER`,
    `CRT_DATE`,
    `NON_DISC`,
    `UPD_USER`,
    `EST_AMT`,
    `EST_COST`,
    `UPD_DATE`,
    `LOS`,
    `DIAG_NOTE`,
    `USE_CORP_FLOATER`,
    `PROC_CODE`,
    `REPLICATIONDATETIME`,
    `ACTUAL_ROOM_TYPE`,
    `PCSCODE1`,
    `PCSCODE2`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_EPISODE
) AS CPE1
  ON CP.`PREAUTH_ID` = CPE1.`PREAUTH_ID`
LEFT JOIN (
  SELECT
    `PREAUTH_EPISODE_ID`,
    SUM(`APP_AMT`) AS `APP_AMT`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_EPISODE_ITEM
  GROUP BY
    `PREAUTH_EPISODE_ID`
) AS CPEI
  ON CPE1.`PREAUTH_EPISODE_ID` = CPEI.`PREAUTH_EPISODE_ID`
/* where CP.\"PREAUTH_ID\" in ('40','45','51','7') */
/* WHERE CAST(CP.\"CRT_DATE\" AS DATE)<CAST(NOW() AS DATE) */
LEFT JOIN (
  SELECT
    CASE
      WHEN COUNT(`FREE_FORM_QTN`) = 0
      THEN NULL
      ELSE ARRAY_JOIN(
        TRANSFORM(
          REVERSE(
            ARRAY_SORT(COLLECT_LIST(STRUCT(`CRT_DATE` AS k0, CAST(`FREE_FORM_QTN` AS STRING) AS v)))
          ),
          x -> x.v
        ),
        '//'
      )
    END AS free_form_qtn,
    `PREAUTH_EPISODE_ID`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_PEND_REASON
  GROUP BY
    `PREAUTH_EPISODE_ID`
) AS cpr
  ON cpr.`PREAUTH_EPISODE_ID` = CPE1.`PREAUTH_EPISODE_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_PREAUTH_EPISODE_WORK_ITEM AS a
  ON CPE1.`PREAUTH_EPISODE_ID` = a.`PREAUTH_EPISODE_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_WORK_ITEM AS b
  ON a.`WORK_ITEM_ID` = b.`WORK_ITEM_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.CA_WORK_TYPE AS WT
  ON wt.`WORK_TYPE_ID` = b.`WORK_TYPE_ID`
LEFT JOIN `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.PR_TRACKER_WRK AS PTW
  ON CP.`PREAUTH_ID` = PTW.`PREAUTH_ID`
LEFT JOIN (
  SELECT
    `DB_DISABILITY`.`DIS_CODE`,
    MAX(`DB_DISABILITY`.`EDESC`) AS `EDESC`
  FROM `nivabupa_{env}_maximus_catalog`.nivabupa_maximus_raw.DB_DISABILITY
  GROUP BY
    `DIS_CODE`
) AS dd
  ON dd.`DIS_CODE` = CPE1.`DIAG_CODE`
WHERE
  (
    CP.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR CPE1.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR a.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR b.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR WT.`REPLICATIONDATETIME` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  ) /* PTW.\"REPLICATIONDATETIME\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' */
"""), ['PROV_CODE', 'PREAUTH_ID', 'PATIENT_NO', 'ADMISSION_VISIT_DATE', 'LOS', 'ADD_COPAY_BED_TYPE', 'POLICY_NO', 'LINE_OF_TREATMENT', 'DISCHARGE_DATE', 'DIAG_CODE', 'STATUS', 'APP_AMT', 'CRT_DATE', 'UPD_DATE', 'REPLICATIONDATETIME', 'TD_SURGERY_DATE', 'EP_FAX_NOTES', 'EPISODE_ORDER', 'CRT_DATE_CPE1', 'NON_DISC', 'UPD_USER', 'EST_AMT', 'EST_COST', 'UPD_DATE_EPISODE', 'CRT_DATE_EPISODE', 'CONT_NO', 'CONT_YYMM', 'MBR_NO', 'diagnosis_note', 'corp_floater_flag', 'work_type_description', 'free_form_quotation', 'icd_description', 'procedure_code', 'available_si', 'rep1', 'rep2', 'rep3', 'rep4', 'rep5', 'actual_room_type', 'pcscode1', 'pcscode2'])
    df_row3 = talend_schema(df_row3, [('PROV_CODE', 'String'), ('PREAUTH_ID', 'String'), ('PATIENT_NO', 'String'), ('ADMISSION_VISIT_DATE', 'Date'), ('LOS', 'Integer'), ('ADD_COPAY_BED_TYPE', 'String'), ('POLICY_NO', 'String'), ('LINE_OF_TREATMENT', 'String'), ('DISCHARGE_DATE', 'Date'), ('DIAG_CODE', 'String'), ('STATUS', 'String'), ('APP_AMT', 'BigDecimal'), ('CRT_DATE', 'Date'), ('UPD_DATE', 'Date'), ('REPLICATIONDATETIME', 'Date'), ('TD_SURGERY_DATE', 'Date'), ('EP_FAX_NOTES', 'String'), ('EPISODE_ORDER', 'Integer'), ('CRT_DATE_CPE1', 'Date'), ('NON_DISC', 'String'), ('UPD_USER', 'String'), ('EST_AMT', 'BigDecimal'), ('EST_COST', 'BigDecimal'), ('UPD_DATE_EPISODE', 'Date'), ('CRT_DATE_EPISODE', 'Date'), ('CONT_NO', 'String'), ('CONT_YYMM', 'String'), ('MBR_NO', 'String'), ('diagnosis_note', 'String'), ('corp_floater_flag', 'String'), ('work_type_description', 'String'), ('free_form_quotation', 'String'), ('icd_description', 'String'), ('procedure_code', 'String'), ('available_si', 'BigDecimal'), ('rep1', 'Date'), ('rep2', 'Date'), ('rep3', 'Date'), ('rep4', 'Date'), ('rep5', 'Date'), ('actual_room_type', 'String'), ('pcscode1', 'String'), ('pcscode2', 'String')])
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_row3, ['PREAUTH_ID', 'EPISODE_ORDER'], case_sensitive=False)
    df_row5 = _uniq
    # --- tMap tMap_1
    _m = df_row5.alias('row5')
    _m = _m.withColumn("__var_rep", F.timestamp_millis(F.greatest(F.when(F.col("row5.REPLICATIONDATETIME").isNotNull(), F.unix_millis(F.col("row5.REPLICATIONDATETIME"))).otherwise(F.lit(0)), F.greatest(F.when(F.col("row5.rep1").isNotNull(), F.unix_millis(F.col("row5.rep1"))).otherwise(F.lit(0)), F.greatest(F.when(F.col("row5.rep2").isNotNull(), F.unix_millis(F.col("row5.rep2"))).otherwise(F.lit(0)), F.greatest(F.when(F.col("row5.rep3").isNotNull(), F.unix_millis(F.col("row5.rep3"))).otherwise(F.lit(0)), F.greatest(F.when(F.col("row5.rep4").isNotNull(), F.unix_millis(F.col("row5.rep4"))).otherwise(F.lit(0)), F.when(F.col("row5.rep5").isNotNull(), F.unix_millis(F.col("row5.rep5"))).otherwise(F.lit(0)))))))))
    df_copyOfout1 = _m.select(
    F.col("row5.PROV_CODE").alias('provider_id'),
    F.col("row5.PREAUTH_ID").alias('preauth_id'),
    F.col("row5.POLICY_NO").alias('policy_no'),
    F.col("row5.PATIENT_NO").alias('patient_id'),
    F.col("row5.LINE_OF_TREATMENT").alias('treatment_type'),
    F.col("row5.ADMISSION_VISIT_DATE").alias('admission_date'),
    F.col("row5.DISCHARGE_DATE").alias('proposed_discharge_date'),
    F.col("row5.LOS").alias('los'),
    F.col("row5.ADD_COPAY_BED_TYPE").alias('room_type'),
    F.col("row5.DIAG_CODE").alias('primary_disease_condition_code_icd'),
    F.col("row5.STATUS").alias('cashless_reimbursement_status'),
    F.col("row5.EST_AMT").alias('preauth_reqeust_amt'),
    F.col("row5.EST_AMT").alias('preauth_discharge_claimed_amt'),
    F.col("row5.EST_COST").alias('preauth_discharge_approved_amt'),
    F.col("row5.CRT_DATE_EPISODE").alias('initial_preauth_request_date'),
    F.col("row5.UPD_DATE_EPISODE").alias('initial_preauth_approval_date'),
    F.col("row5.CRT_DATE_EPISODE").alias('discharge_request_date'),
    F.col("row5.UPD_DATE_EPISODE").alias('discharge_approval_date'),
    F.col("row5.APP_AMT").alias('preauth_approved_amt'),
    F.lit(context.source_system).alias('source_application'),
    F.col("__var_rep").alias('replicationdatetime'),
    F.col("row5.CRT_DATE").alias('create_datetime_src'),
    F.col("row5.UPD_DATE").alias('upd_datetime_src'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit('no').alias('deletion_status'),
    F.col("row5.EP_FAX_NOTES").alias('ep_fax_notes'),
    F.col("row5.EPISODE_ORDER").alias('episode_order'),
    F.col("row5.CRT_DATE_CPE1").alias('episode_order_create_date'),
    F.col("row5.NON_DISC").alias('non_disclosure'),
    F.col("row5.UPD_USER").alias('episode_order_amended_by'),
    F.col("row5.TD_SURGERY_DATE").alias('surgery_date'),
    F.col("row5.CONT_NO").alias('cont_no'),
    F.col("row5.CONT_YYMM").alias('cont_yymm'),
    F.col("row5.MBR_NO").alias('member_no'),
    F.col("row5.diagnosis_note").alias('diagnosis_note'),
    F.col("row5.corp_floater_flag").alias('corp_floater_flag'),
    F.col("row5.work_type_description").alias('work_type_description'),
    F.col("row5.free_form_quotation").alias('free_form_quotation'),
    F.col("row5.icd_description").alias('icd_description'),
    F.col("row5.procedure_code").alias('procedure_code'),
    F.col("row5.available_si").alias('available_si'),
    F.col("row5.actual_room_type").alias('actual_room_type'),
    F.col("row5.pcscode1").alias('pcscode1'),
    F.col("row5.pcscode2").alias('pcscode2')
)
    # --- tPostgresqlOutput tDBOutput_7 (claims_preauth)
    _t = f"nivabupa_{env}_claims_catalog.nivabupa_claims_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout1.select(F.col("provider_id").alias("provider_id"), F.col("preauth_id").alias("preauth_id"), F.col("policy_no").alias("policy_no"), F.col("patient_id").alias("patient_id"), F.col("treatment_type").alias("treatment_type"), F.col("admission_date").alias("admission_date"), F.col("proposed_discharge_date").alias("proposed_discharge_date"), F.col("los").alias("los"), F.col("room_type").alias("room_type"), F.col("primary_disease_condition_code_icd").alias("primary_disease_condition_code_icd"), F.col("cashless_reimbursement_status").alias("cashless_reimbursement_status"), F.col("preauth_reqeust_amt").alias("preauth_reqeust_amt"), F.col("preauth_discharge_claimed_amt").alias("preauth_discharge_claimed_amt"), F.col("preauth_discharge_approved_amt").alias("preauth_discharge_approved_amt"), F.col("initial_preauth_request_date").alias("initial_preauth_request_date"), F.col("initial_preauth_approval_date").alias("initial_preauth_approval_date"), F.col("discharge_request_date").alias("discharge_request_date"), F.col("discharge_approval_date").alias("discharge_approval_date"), F.col("preauth_approved_amt").alias("preauth_approved_amt"), F.col("source_application").alias("source_application"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("ep_fax_notes").alias("ep_fax_notes"), F.col("episode_order").alias("episode_order"), F.col("episode_order_create_date").alias("episode_order_create_date"), F.col("non_disclosure").alias("non_disclosure"), F.col("episode_order_amended_by").alias("episode_order_amended_by"), F.col("surgery_date").alias("surgery_date"), F.col("cont_no").alias("cont_no"), F.col("cont_yymm").alias("cont_yymm"), F.col("member_no").alias("member_no"), F.col("diagnosis_note").alias("diagnosis_note"), F.col("corp_floater_flag").alias("corp_floater_flag"), F.col("work_type_description").alias("work_type_description"), F.col("free_form_quotation").alias("free_form_quotation"), F.col("icd_description").alias("icd_description"), F.col("procedure_code").alias("procedure_code"), F.col("available_si").alias("available_si"), F.col("actual_room_type").alias("actual_room_type"), F.col("pcscode1").alias("pcscode1"), F.col("pcscode2").alias("pcscode2")), _t, 'UPDATE_OR_INSERT', keys=['preauth_id', 'episode_order'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (target_table_hist)
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    # schema cur_claims resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.hist_table_name}` (
  provider_id,
  preauth_id,
  policy_no,
  patient_id,
  treatment_type,
  admission_date,
  proposed_discharge_date,
  los,
  room_type,
  primary_disease_condition_code_icd,
  cashless_reimbursement_status,
  preauth_reqeust_amt,
  preauth_discharge_claimed_amt,
  preauth_discharge_approved_amt,
  initial_preauth_request_date,
  initial_preauth_approval_date,
  discharge_request_date,
  discharge_approval_date,
  preauth_approved_amt,
  source_application,
  replicationdatetime,
  creation_date_and_time,
  create_datetime_src,
  upd_datetime_src,
  last_updated_date_and_time,
  deletion_status,
  ep_fax_notes,
  episode_order,
  episode_order_create_date,
  non_disclosure,
  episode_order_amended_by,
  surgery_date,
  cont_no,
  cont_yymm,
  member_no,
  diagnosis_note,
  balance_si_after_claim,
  icd_description,
  corp_floater_flag,
  work_type_description,
  free_form_quotation,
  available_si,
  procedure_code,
  actual_room_type,
  pcscode1,
  pcscode2
)
SELECT
  provider_id,
  preauth_id,
  policy_no,
  patient_id,
  treatment_type,
  admission_date,
  proposed_discharge_date,
  los,
  room_type,
  primary_disease_condition_code_icd,
  cashless_reimbursement_status,
  preauth_reqeust_amt,
  preauth_discharge_claimed_amt,
  preauth_discharge_approved_amt,
  initial_preauth_request_date,
  initial_preauth_approval_date,
  discharge_request_date,
  discharge_approval_date,
  preauth_approved_amt,
  source_application,
  replicationdatetime,
  creation_date_and_time,
  create_datetime_src,
  upd_datetime_src,
  last_updated_date_and_time,
  deletion_status,
  ep_fax_notes,
  episode_order,
  episode_order_create_date,
  non_disclosure,
  episode_order_amended_by,
  surgery_date,
  cont_no,
  cont_yymm,
  member_no,
  diagnosis_note,
  balance_si_after_claim,
  icd_description,
  corp_floater_flag,
  work_type_description,
  free_form_quotation,
  available_si,
  procedure_code,
  actual_room_type,
  pcscode1,
  pcscode2
FROM `nivabupa_{env}_claims_catalog`.nivabupa_claims_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}' AND LOWER(source_application) = 'maximus'
""")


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
