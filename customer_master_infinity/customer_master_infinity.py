# Databricks notebook source
# Translated from Talend job customer_master_infinity 0.13 (customer_master_infinity/process/customer_master_infinity_0.13.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'customer_master_infinity'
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
 'incremental_day_count': 'Integer',
 'rejection_id': 'Integer',
 'incremental_end_datetime': 'String',
 'delta_table_name': 'String',
 'sourcedblogschema': 'String'}
CONTEXT_DEFAULTS = {'dayscount': None,
 'enddateload': '',
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'last_load_date': '',
 'load_from_date': '01-01-1900 00:00',
 'source_system': 'INFINITY',
 'source_table_name': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'INFINITY',
 'sourcedbserver': '172.23.119.185',
 'startdateload': '',
 'starttime': None,
 'table_name': '',
 'target_table_name': 'customer_master_infinity',
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_mdm_master',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'max_rejection_id': None,
 'rejected_count': None,
 'rejection_reason': '',
 'config_file_path': '"/home/nivanewbi/context_customer_master_infinity.csv"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'rejected_records_table': 'rejected_records',
 'incremental_day_count': None,
 'rejection_id': None,
 'incremental_end_datetime': '',
 'delta_table_name': 'customer_master_infinity_delta',
 'sourcedblogschema': 'log_db'}  # non-secret values from the Talend context file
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
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_2()  # SUBJOB_OK tJava_3 -> tJava_2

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
) AS ab /* select '2025-01-17 00:00:00' last_load_date */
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
    context.source_table_name = 'infinity_member_merged_table'
    print(jstr(jconcat('target_table_name:', context.target_table_name)))
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tLibraryLoad_1()  # COMPONENT_OK tJava_10 -> tLibraryLoad_1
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

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    print(jstr(jconcat('Finished Job : ', jobName)))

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
    sj_tDBConnection_2()  # SUBJOB_OK tDBConnection_4 -> tDBConnection_2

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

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
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1
    sj_tJava_16()  # SUBJOB_OK tJava_1 -> tJava_16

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
    # --- tPostgresqlInput tDBInput_3 (customer_infinity_master_stg)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`upd_datetime_src`) AS last_load_date
FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.target_table_name}`
WHERE
  CAST(upd_datetime_src AS DATE) <= CURRENT_DATE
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

def sj_tJava_14():
    """Talend subjob starting at tJava_14."""
    globalMap["__current_component"] = 'tJava_14'
    # --- tJava tJava_14
    pass  # Talend placeholder code
    sj_tDBRow_2()  # COMPONENT_OK tJava_14 -> tDBRow_2
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_14 -> tSetGlobalVar_1

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_10_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_10_NB_LINE_UPDATED')

def sj_tJava_15():
    """Talend subjob starting at tJava_15."""
    globalMap["__current_component"] = 'tJava_15'
    # --- tJava tJava_15
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_9_NB_LINE_INSERTED')) > 0):  # RunIf tJava_15 -> tDBInput_6
        sj_tDBInput_6()

def sj_tDBInput_6():
    """Talend subjob starting at tDBInput_6."""
    globalMap["__current_component"] = 'tDBInput_6'
    # --- tPostgresqlInput tDBInput_6 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row17 = by_position(read_sql(f"""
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
    df_row17 = talend_schema(df_row17, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_5
    _rows_out = []
    for _r in df_row17.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row17 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_3_NB_LINE_INSERTED') + globalMap.get('tDBOutput_9_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_4()  # SUBJOB_OK tDBInput_6 -> tSendMail_4

def sj_tSendMail_4():
    """Talend subjob starting at tSendMail_4."""
    globalMap["__current_component"] = 'tSendMail_4'
    # --- tSendMail tSendMail_4
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_4_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_1_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_16():
    """Talend subjob starting at tJava_16."""
    globalMap["__current_component"] = 'tJava_16'
    # --- tJava tJava_16
    print(jstr(jconcat('Finished Job : ', jobName)))
    if context.incrementalload:  # RunIf tJava_16 -> tJava_17
        sj_tJava_17()
    if (not context.incrementalload):  # RunIf tJava_16 -> tJava_15
        sj_tJava_15()

def sj_tJava_17():
    """Talend subjob starting at tJava_17."""
    globalMap["__current_component"] = 'tJava_17'
    # --- tJava tJava_17
    pass  # Talend placeholder code
    if ((globalMap.get('tDBOutput_11_NB_LINE_INSERTED') + globalMap.get('tDBOutput_12_NB_LINE_INSERTED')) > 0):  # RunIf tJava_17 -> tDBInput_7
        sj_tDBInput_7()

def sj_tDBInput_7():
    """Talend subjob starting at tDBInput_7."""
    globalMap["__current_component"] = 'tDBInput_7'
    # --- tPostgresqlInput tDBInput_7 (log_db)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row30 = by_position(read_sql(f"""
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
    df_row30 = talend_schema(df_row30, [('rejection_reason', 'String')])
    # --- tJavaRow tJavaRow_6
    _rows_out = []
    for _r in df_row30.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row30 = _r.asDict()
        output_row = {}
        context.rejection_reason = input_row['rejection_reason']
        context.rejected_count = (globalMap.get('tDBOutput_11_NB_LINE_INSERTED') + globalMap.get('tDBOutput_12_NB_LINE_INSERTED'))
        _rows_out.append(tuple(output_row.get(c) for c in ['rejection_reason']))
    sj_tSendMail_5()  # SUBJOB_OK tDBInput_7 -> tSendMail_5

def sj_tSendMail_5():
    """Talend subjob starting at tSendMail_5."""
    globalMap["__current_component"] = 'tSendMail_5'
    # --- tSendMail tSendMail_5
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Data Load Notification - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> Please find the job details below for rejected records:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Source Read Count: '), globalMap.get('tDBInput_4_NB_LINE')), '</p>\r\n<p>Target Loaded Count: '), globalMap.get('tDBOutput_10_NB_LINE_INSERTED')), '</p>\r\n<p>Data Validation Failed Count: '), context.rejected_count), '</p>\r\n<p>Data Validation Failure Reasons: '), context.rejection_reason), '</p>\r\n<p>Link to Click Dashboard: __link__</p>\r\n\r\n\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc=None, bcc=None, text_subtype='html', auth=True, dbutils=dbutils, env=env, die_on_error=True)

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (infinity_member_merged_table)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row1 = by_position(read_sql(f"""
WITH RankedApplications AS (
  SELECT
    CASE
      WHEN pr.`partner_code` IS NULL
      THEN 'INFINITYNA'
      ELSE CONCAT('INFINITY', COALESCE(pr.`partner_code`, ''))
    END AS pr_source_application,
    NULL AS Entity_ID,
    pr.`member_title`,
    pr.`member_name`,
    pr.`first_name`,
    pr.`middle_name`,
    pr.`last_name`,
    pr.`dob`,
    (
      CASE
        WHEN CURRENT_DATE >= pr.`dob`
        THEN YEAR(CURRENT_DATE) - YEAR(pr.`dob`) - CASE
          WHEN DATE_FORMAT(CURRENT_DATE, 'MMddHHmmss') < DATE_FORMAT(pr.`dob`, 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(pr.`dob`) - YEAR(CURRENT_DATE) - CASE
            WHEN DATE_FORMAT(pr.`dob`, 'MMddHHmmss') < DATE_FORMAT(CURRENT_DATE, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS age,
    pr.`gender`,
    CASE
      WHEN LENGTH(TRIM(pr.`mobile1`)) < 10 OR LENGTH(TRIM(pr.`mobile1`)) > 13
      THEN NULL
      ELSE pr.`mobile1`
    END AS `mobile1`,
    pr.`email`,
    COALESCE(pr.`coi_number`, pr.`member_number`) AS `coi_number`,
    CASE
      WHEN LENGTH(TRIM(pr.`mobile2`)) < 10 OR LENGTH(TRIM(pr.`mobile2`)) > 13
      THEN NULL
      ELSE pr.`mobile2`
    END AS `mobile2`,
    pr.`occupation`, /* pr.\"mobile2\", */
    COALESCE(pr.`membership_number`, '0') AS `membership_number`,
    COALESCE(pr.`member_number`, '0') AS `member_number`,
    pd.`partner_id`,
    pr.`relationship`,
    pr.`is_proposer`,
    pd.`cont_no`,
    pr.`application_number`,
    pd.`application_id`,
    pd.`lg_name`,
    pr.`create_datetime_src`,
    pr.`upd_datetime_src`,
    pr.`replicationdatetime`,
    pr.`deletion_status`,
    pr.`memberid`,
    pd.`partner_code`,
    ROW_NUMBER() OVER (
      PARTITION BY pr.`application_number`, pr.`memberid`
      ORDER BY pr.`create_datetime_src` DESC NULLS FIRST
    ) AS row_num_RANK,
    CASE
      WHEN LENGTH(TRIM(pr.`mobile1`)) < 10 OR LENGTH(TRIM(pr.`mobile1`)) > 13
      THEN 0
      ELSE 1
    END AS flg1,
    CASE
      WHEN LENGTH(TRIM(pr.`mobile2`)) < 10 OR LENGTH(TRIM(pr.`mobile2`)) > 13
      THEN 0
      ELSE 1
    END AS flg2
  FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_member_merged_table AS pr
  LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl AS pd
    ON pr.`application_number` = pd.`application_number`
  WHERE
    CAST(pr.`create_datetime_src` AS DATE) >= '2020-04-01'
    AND TRIM(pr.`application_number`) <> ''
)
SELECT
  *
FROM RankedApplications
WHERE
  row_num_RANK = 1
"""), ['source_application', 'Entity_ID', 'member_title', 'member_name', 'first_name', 'middle_name', 'last_name', 'dob', 'age', 'gender', 'mobile1', 'email', 'coi_number', 'mobile2', 'occupation', 'membership_number', 'member_number', 'partner_id', 'relationship', 'is_proposer', 'cont_no', 'application_number', 'application_id', 'lg_name', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'deletion_status', 'memberid', 'partner_code', 'row_num_RANK', 'flg1', 'flg2'])
    df_row1 = talend_schema(df_row1, [('source_application', 'String'), ('Entity_ID', 'String'), ('member_title', 'String'), ('member_name', 'String'), ('first_name', 'String'), ('middle_name', 'String'), ('last_name', 'String'), ('dob', 'Date'), ('age', 'Integer'), ('gender', 'String'), ('mobile1', 'String'), ('email', 'String'), ('coi_number', 'String'), ('mobile2', 'String'), ('occupation', 'String'), ('membership_number', 'String'), ('member_number', 'String'), ('partner_id', 'String'), ('relationship', 'String'), ('is_proposer', 'String'), ('cont_no', 'String'), ('application_number', 'String'), ('application_id', 'String'), ('lg_name', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('deletion_status', 'String'), ('memberid', 'String'), ('partner_code', 'String'), ('row_num_RANK', 'Integer'), ('flg1', 'Integer'), ('flg2', 'Integer')])
    df_row1 = java_trim(df_row1, ['source_application', 'Entity_ID', 'member_title', 'member_name', 'first_name', 'middle_name', 'last_name', 'gender', 'mobile1', 'email', 'coi_number', 'mobile2', 'occupation', 'membership_number', 'member_number', 'partner_id', 'relationship', 'is_proposer', 'cont_no', 'application_number', 'application_id', 'lg_name', 'deletion_status', 'memberid', 'partner_code'])  # Talend trims these on read
    # --- tMap tMap_1
    _m = df_row1.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row1')
    _m = _m.withColumn("__var_source_application", concat_java(F.lit('infinity '), F.when(((F.col("row1.partner_code").isNull() | (F.col("row1.partner_code") == F.lit(''))) | (F.length(TRIM(F.col("row1.partner_code"))) == F.lit(0))), F.lit('NA')).otherwise(F.col("row1.partner_code"))))
    _m = _m.withColumn("__var_app_no_flg", F.when(ISNULL(F.col("row1.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_createdatetime_src_flg", isDate(F.coalesce(F.date_format(F.col("row1.create_datetime_src"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_dob_flg", isDate(F.coalesce(F.date_format(F.col("row1.dob"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_mob_flg", F.when(((F.col("row1.flg1") == F.lit(0)) | (F.col("row1.flg2") == F.lit(0))), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_mob_msg", F.when((F.col("__var_mob_flg") == F.lit(False)), F.lit('mobile_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_app_no_msg", F.when((F.col("__var_app_no_flg") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_createdatetime_src_msg", F.when((F.col("__var_createdatetime_src_flg") == F.lit(False)), F.lit('create_datetime_src')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_dob_msg", F.when((F.col("__var_dob_flg") == F.lit(False)), F.lit('dob')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((F.col("__var_app_no_flg") == F.lit(True)) & (F.col("__var_createdatetime_src_flg") == F.lit(True))) & (F.col("__var_dob_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(F.when((F.col("__var_app_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_app_no_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_createdatetime_src_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_createdatetime_src_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_mob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_mob_msg"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_dob_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(F.when((F.col("__var_app_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_app_no_msg"))), F.when((F.col("__var_createdatetime_src_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_createdatetime_src_msg")))), F.when((F.col("__var_mob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_mob_msg")))), F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_dob_msg")))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & F.col("__var_rejection_reason").contains(F.lit('invalid format'))), F.lit(True)).otherwise(F.lit(False))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', 1, 1, F.lit(True), F.lit(None))  # Numeric.sequence, row by row
    df_copyOfcopyOfvalidation_records = _m.filter(F.col("__var_app_no_flg")).select(
    UPCASE(F.col("__var_source_application")).alias('source_application'),
    F.col("row1.Entity_ID").alias('entity_id'),
    F.col("row1.member_title").alias('title'),
    F.col("row1.member_name").alias('name'),
    F.col("row1.first_name").alias('first_name'),
    F.col("row1.middle_name").alias('middle_name'),
    F.col("row1.last_name").alias('last_name'),
    F.col("row1.dob").alias('dob'),
    F.col("row1.age").alias('age'),
    F.col("row1.gender").alias('gender'),
    F.lit('NA').alias('Height'),
    F.lit(None).alias('Weight'),
    F.lit('NA').alias('Nationality'),
    F.lit('NA').alias('Landlinenumber'),
    F.col("row1.mobile1").alias('mobile_number'),
    F.col("row1.email").alias('email_id'),
    F.when(ISNULL(F.col("row1.coi_number")), F.lit('NA')).otherwise(F.col("row1.coi_number")).alias('certificate_number'),
    F.col("row1.mobile2").alias('alternate_number1'),
    F.lit(None).alias('Annual_income'),
    F.col("row1.occupation").alias('occupation'),
    F.lit('NA').alias('marital_status'),
    F.lit('NA').alias('Education_details'),
    F.lit('NA').alias('Citizenship'),
    F.lit('NA').alias('PEP'),
    F.lit('NA').alias('Alternate_Number2'),
    F.when(ISNULL(F.col("row1.membership_number")), F.lit('NA')).otherwise(F.col("row1.membership_number")).alias('membership_id'),
    F.when(ISNULL(F.col("row1.member_number")), F.lit('NA')).otherwise(F.col("row1.member_number")).alias('member_no'),
    F.when(ISNULL(F.col("row1.partner_id")), F.lit('NA')).otherwise(F.col("row1.partner_id")).alias('customer_id'),
    F.col("row1.relationship").alias('relationship_with_proposer'),
    F.when(ISNULL(F.col("row1.is_proposer")), F.lit('NA')).otherwise(F.col("row1.is_proposer")).alias('is_proposer'),
    F.when(ISNULL(F.col("row1.cont_no")), F.lit('NA')).otherwise(F.col("row1.cont_no")).alias('cont_no'),
    F.when(ISNULL(F.col("row1.application_number")), F.lit('NA')).otherwise(F.col("row1.application_number")).alias('application_no'),
    F.when(ISNULL(F.col("row1.application_id")), F.lit('NA')).otherwise(F.col("row1.application_id")).alias('application_id'),
    F.when(ISNULL(F.col("row1.lg_name")), F.lit('NA')).otherwise(F.col("row1.lg_name")).alias('partner_fls_name'),
    F.col("row1.create_datetime_src").alias('create_datetime_src'),
    F.col("row1.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row1.replicationdatetime").alias('replicationdatetime'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row1.memberid").alias('application_form_id')
)
    df_copyOfcopyOfmandatory_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("row1.application_number").alias('application_number'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_copyOfcopyOfinvalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("row1.application_number").alias('application_number'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tPostgresqlOutput tDBOutput_1 (customer_master_infinity)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfcopyOfvalidation_records.select(F.col("source_application").alias("source_application"), F.col("entity_id").alias("entity_id"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("gender").alias("gender"), F.col("Height").alias("height"), F.col("Weight").alias("weight"), F.col("Nationality").alias("nationality"), F.col("Landlinenumber").alias("landlinenumber"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("certificate_number").alias("certificate_number"), F.col("alternate_number1").alias("alternate_number1"), F.col("Annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("marital_status").alias("marital_status"), F.col("Education_details").alias("education_details"), F.col("Citizenship").alias("citizenship"), F.col("PEP").alias("pep"), F.col("Alternate_Number2").alias("alternate_number2"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("is_proposer").alias("is_proposer"), F.col("cont_no").alias("cont_no"), F.col("application_no").alias("application_no"), F.col("application_id").alias("application_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("application_form_id").alias("application_form_id")), _t, 'INSERT', keys=['application_no', 'application_form_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_copyOfcopyOfmandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('member_number', None, False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_3
    _m = df_row2.alias('row2')
    df_copyOfcopyOfout1_1 = _m.select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('customer master infinity data validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_3 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfout1_1.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row8 = write_json_field(df_copyOfcopyOfinvalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('member_number', 'member_number', False), ('application_number', 'application_number', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_4
    _m = df_row8.alias('row8')
    df_copyOfcopyOfcopyOfout1_0 = _m.select(
    F.col("row8.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row8.source_field").alias('source_field'),
    F.col("row8.root").alias('rejected_record'),
    F.col("row8.rejection_reason").alias('rejection_reason'),
    F.lit('customer master infinity data validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_9 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfcopyOfout1_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (infinity_member_merged_table)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema log_db resolved at translation time from context.sourcedblogschema
    df_row11 = by_position(read_sql(f"""
WITH RankedApplications AS (
  SELECT
    CASE
      WHEN pr.`partner_code` IS NULL
      THEN 'INFINITYNA'
      ELSE CONCAT('INFINITY', COALESCE(pr.`partner_code`, ''))
    END AS pr_source_application,
    NULL AS Entity_ID,
    pr.`member_title`,
    pr.`member_name`,
    pr.`first_name`,
    pr.`middle_name`,
    pr.`last_name`,
    pr.`dob`,
    (
      CASE
        WHEN CURRENT_DATE >= pr.`dob`
        THEN YEAR(CURRENT_DATE) - YEAR(pr.`dob`) - CASE
          WHEN DATE_FORMAT(CURRENT_DATE, 'MMddHHmmss') < DATE_FORMAT(pr.`dob`, 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(pr.`dob`) - YEAR(CURRENT_DATE) - CASE
            WHEN DATE_FORMAT(pr.`dob`, 'MMddHHmmss') < DATE_FORMAT(CURRENT_DATE, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS age,
    pr.`gender`,
    CASE
      WHEN LENGTH(TRIM(pr.`mobile1`)) < 10 OR LENGTH(TRIM(pr.`mobile1`)) > 13
      THEN NULL
      ELSE pr.`mobile1`
    END AS `mobile1`,
    pr.`email`,
    COALESCE(pr.`coi_number`, pr.`member_number`) AS `coi_number`,
    CASE
      WHEN LENGTH(TRIM(pr.`mobile2`)) < 10 OR LENGTH(TRIM(pr.`mobile2`)) > 13
      THEN NULL
      ELSE pr.`mobile2`
    END AS `mobile2`,
    pr.`occupation`, /* pr.\"mobile2\", */
    COALESCE(pr.`membership_number`, '0') AS `membership_number`,
    COALESCE(pr.`member_number`, '0') AS `member_number`,
    pd.`partner_id`,
    pr.`relationship`,
    pr.`is_proposer`,
    pd.`cont_no`,
    pr.`application_number`,
    pd.`application_id`,
    pd.`lg_name`,
    pr.`create_datetime_src`,
    pr.`upd_datetime_src`,
    pr.`replicationdatetime`,
    pr.`deletion_status`,
    pr.`memberid`,
    pd.`partner_code`,
    ROW_NUMBER() OVER (
      PARTITION BY pr.`application_number`, pr.`memberid`
      ORDER BY pr.`create_datetime_src` DESC NULLS FIRST
    ) AS row_num_RANK,
    CASE
      WHEN LENGTH(TRIM(pr.`mobile1`)) < 10 OR LENGTH(TRIM(pr.`mobile1`)) > 13
      THEN 0
      ELSE 1
    END AS flg1,
    CASE
      WHEN LENGTH(TRIM(pr.`mobile2`)) < 10 OR LENGTH(TRIM(pr.`mobile2`)) > 13
      THEN 0
      ELSE 1
    END AS flg2
  FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_member_merged_table AS pr
  LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl AS pd
    ON pr.`application_number` = pd.`application_number`
  /* where (pr.\"upd_datetime_src\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' */
  /* or pr.\"replicationdatetime\" between '{context.last_load_date}' and '{context.incremental_end_datetime}' ) */
  WHERE
    TRIM(pr.`application_number`) <> ''
    AND (
      pr.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR pr.replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR pr.creation_date_and_time BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
    AND pr.`application_number` IN (
      SELECT
        application_number
      FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
    )
)
SELECT
  *
FROM RankedApplications
WHERE
  row_num_RANK = 1
"""), ['source_application', 'Entity_ID', 'member_title', 'member_name', 'first_name', 'middle_name', 'last_name', 'dob', 'age', 'gender', 'mobile1', 'email', 'coi_number', 'mobile2', 'occupation', 'membership_number', 'member_number', 'partner_id', 'relationship', 'is_proposer', 'cont_no', 'application_number', 'application_id', 'lg_name', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'deletion_status', 'memberid', 'partner_code', 'row_num_RANK', 'flg1', 'flg2'])
    df_row11 = talend_schema(df_row11, [('source_application', 'String'), ('Entity_ID', 'String'), ('member_title', 'String'), ('member_name', 'String'), ('first_name', 'String'), ('middle_name', 'String'), ('last_name', 'String'), ('dob', 'Date'), ('age', 'Integer'), ('gender', 'String'), ('mobile1', 'String'), ('email', 'String'), ('coi_number', 'String'), ('mobile2', 'String'), ('occupation', 'String'), ('membership_number', 'String'), ('member_number', 'String'), ('partner_id', 'String'), ('relationship', 'String'), ('is_proposer', 'String'), ('cont_no', 'String'), ('application_number', 'String'), ('application_id', 'String'), ('lg_name', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('deletion_status', 'String'), ('memberid', 'String'), ('partner_code', 'String'), ('row_num_RANK', 'Integer'), ('flg1', 'Integer'), ('flg2', 'Integer')])
    df_row11 = java_trim(df_row11, ['source_application', 'Entity_ID', 'member_title', 'member_name', 'first_name', 'middle_name', 'last_name', 'gender', 'mobile1', 'email', 'coi_number', 'mobile2', 'occupation', 'membership_number', 'member_number', 'partner_id', 'relationship', 'is_proposer', 'cont_no', 'application_number', 'application_id', 'lg_name', 'deletion_status', 'memberid', 'partner_code'])  # Talend trims these on read
    globalMap["tDBInput_4_NB_LINE"] = df_row11.count()
    # --- tMap tMap_5
    _m = df_row11.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row11')
    _m = _m.withColumn("__var_source_application", concat_java(F.lit('infinity '), F.when(((F.col("row11.partner_code").isNull() | (F.col("row11.partner_code") == F.lit(''))) | (F.length(TRIM(F.col("row11.partner_code"))) == F.lit(0))), F.lit('NA')).otherwise(F.col("row11.partner_code"))))
    _m = _m.withColumn("__var_app_no_flg", F.when(ISNULL(F.col("row11.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_createdatetime_src_flg", isDate(F.coalesce(F.date_format(F.col("row11.create_datetime_src"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_dob_flg", isDate(F.coalesce(F.date_format(F.col("row11.dob"), "EEE MMM dd HH:mm:ss zzz yyyy"), F.lit("null")), 'EEE MMM dd HH:mm:ss zzz yyyy'))
    _m = _m.withColumn("__var_mob_flg", F.when(((F.col("row11.flg1") == F.lit(0)) | (F.col("row11.flg2") == F.lit(0))), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_mob_msg", F.when((F.col("__var_mob_flg") == F.lit(False)), F.lit('mobile_no')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_app_no_msg", F.when((F.col("__var_app_no_flg") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_createdatetime_src_msg", F.when((F.col("__var_createdatetime_src_flg") == F.lit(False)), F.lit('create_datetime_src')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_dob_msg", F.when((F.col("__var_dob_flg") == F.lit(False)), F.lit('dob')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when((((F.col("__var_app_no_flg") == F.lit(True)) & (F.col("__var_createdatetime_src_flg") == F.lit(True))) & (F.col("__var_dob_flg") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(concat_java(concat_java(F.when((F.col("__var_app_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_app_no_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_createdatetime_src_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_createdatetime_src_msg"), F.lit(' is null')), F.lit(' ; ')))), F.when((F.col("__var_mob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_mob_msg"), F.lit(' invalid format')), F.lit(' ; ')))), F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_dob_msg"), F.lit(' is null')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_source_field", concat_java(concat_java(concat_java(F.when((F.col("__var_app_no_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_app_no_msg"))), F.when((F.col("__var_createdatetime_src_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_createdatetime_src_msg")))), F.when((F.col("__var_mob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_mob_msg")))), F.when((F.col("__var_dob_msg") == F.lit('')), F.lit('')).otherwise(concat_java(F.lit(' ; '), F.col("__var_dob_msg")))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & F.col("__var_rejection_reason").contains(F.lit('invalid format'))), F.lit(True)).otherwise(F.lit(False))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', 1, 1, F.lit(True), F.lit(None))  # Numeric.sequence, row by row
    df_copyOfcopyOfcopyOfvalidation_records = _m.filter(F.col("__var_app_no_flg")).select(
    UPCASE(F.col("__var_source_application")).alias('source_application'),
    F.col("row11.Entity_ID").alias('entity_id'),
    F.col("row11.member_title").alias('title'),
    F.col("row11.member_name").alias('name'),
    F.col("row11.first_name").alias('first_name'),
    F.col("row11.middle_name").alias('middle_name'),
    F.col("row11.last_name").alias('last_name'),
    F.col("row11.dob").alias('dob'),
    F.col("row11.age").alias('age'),
    F.col("row11.gender").alias('gender'),
    F.lit('NA').alias('Height'),
    F.lit(None).alias('Weight'),
    F.lit('NA').alias('Nationality'),
    F.lit('NA').alias('Landlinenumber'),
    F.col("row11.mobile1").alias('mobile_number'),
    F.col("row11.email").alias('email_id'),
    F.when(ISNULL(F.col("row11.coi_number")), F.lit('NA')).otherwise(F.col("row11.coi_number")).alias('certificate_number'),
    F.col("row11.mobile2").alias('alternate_number1'),
    F.lit(None).alias('Annual_income'),
    F.col("row11.occupation").alias('occupation'),
    F.lit('NA').alias('marital_status'),
    F.lit('NA').alias('Education_details'),
    F.lit('NA').alias('Citizenship'),
    F.lit('NA').alias('PEP'),
    F.lit('NA').alias('Alternate_Number2'),
    F.when(ISNULL(F.col("row11.membership_number")), F.lit('NA')).otherwise(F.col("row11.membership_number")).alias('membership_id'),
    F.when(ISNULL(F.col("row11.member_number")), F.lit('NA')).otherwise(F.col("row11.member_number")).alias('member_no'),
    F.when(ISNULL(F.col("row11.partner_id")), F.lit('NA')).otherwise(F.col("row11.partner_id")).alias('customer_id'),
    F.col("row11.relationship").alias('relationship_with_proposer'),
    F.when(ISNULL(F.col("row11.is_proposer")), F.lit('NA')).otherwise(F.col("row11.is_proposer")).alias('is_proposer'),
    F.when(ISNULL(F.col("row11.cont_no")), F.lit('NA')).otherwise(F.col("row11.cont_no")).alias('cont_no'),
    F.when(ISNULL(F.col("row11.application_number")), F.lit('NA')).otherwise(F.col("row11.application_number")).alias('application_no'),
    F.when(ISNULL(F.col("row11.application_id")), F.lit('NA')).otherwise(F.col("row11.application_id")).alias('application_id'),
    F.when(ISNULL(F.col("row11.lg_name")), F.lit('NA')).otherwise(F.col("row11.lg_name")).alias('partner_fls_name'),
    F.col("row11.create_datetime_src").alias('create_datetime_src'),
    F.col("row11.upd_datetime_src").alias('upd_datetime_src'),
    F.col("row11.replicationdatetime").alias('replicationdatetime'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row11.memberid").alias('application_form_id')
)
    df_copyOfcopyOfcopyOfmandatory_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("row11.application_number").alias('application_number'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    df_copyOfcopyOfcopyOfinvalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("row11.application_number").alias('application_number'),
    F.col("__var_rejection_id").alias('rejection_id')
)
    # --- tPostgresqlOutput tDBOutput_10 (customer_master_infinity)
    _t = f"nivabupa_{env}_mdm_master_catalog.nivabupa_mdm_master_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfcopyOfcopyOfvalidation_records.select(F.col("source_application").alias("source_application"), F.col("entity_id").alias("entity_id"), F.col("title").alias("title"), F.col("name").alias("name"), F.col("first_name").alias("first_name"), F.col("middle_name").alias("middle_name"), F.col("last_name").alias("last_name"), F.col("dob").alias("dob"), F.col("age").alias("age"), F.col("gender").alias("gender"), F.col("Height").alias("height"), F.col("Weight").alias("weight"), F.col("Nationality").alias("nationality"), F.col("Landlinenumber").alias("landlinenumber"), F.col("mobile_number").alias("mobile_number"), F.col("email_id").alias("email_id"), F.col("certificate_number").alias("certificate_number"), F.col("alternate_number1").alias("alternate_number1"), F.col("Annual_income").alias("annual_income"), F.col("occupation").alias("occupation"), F.col("marital_status").alias("marital_status"), F.col("Education_details").alias("education_details"), F.col("Citizenship").alias("citizenship"), F.col("PEP").alias("pep"), F.col("Alternate_Number2").alias("alternate_number2"), F.col("membership_id").alias("membership_id"), F.col("member_no").alias("member_no"), F.col("customer_id").alias("customer_id"), F.col("relationship_with_proposer").alias("relationship_with_proposer"), F.col("is_proposer").alias("is_proposer"), F.col("cont_no").alias("cont_no"), F.col("application_no").alias("application_no"), F.col("application_id").alias("application_id"), F.col("partner_fls_name").alias("partner_fls_name"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("application_form_id").alias("application_form_id")), _t, 'INSERT', keys=['application_no', 'application_form_id'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_3
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row12 = write_json_field(df_copyOfcopyOfcopyOfmandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('member_number', None, False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_6
    _m = df_row12.alias('row12')
    df_copyOfcopyOfcopyOfout1_1 = _m.select(
    F.col("row12.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row12.source_field").alias('source_field'),
    F.col("row12.root").alias('rejected_record'),
    F.col("row12.rejection_reason").alias('rejection_reason'),
    F.lit('customer master infinity data validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_11 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfcopyOfout1_1.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_4
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row13 = write_json_field(df_copyOfcopyOfcopyOfinvalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('member_number', 'member_number', False), ('application_number', 'application_number', True)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_7
    _m = df_row13.alias('row13')
    df_copyOfcopyOfcopyOfcopyOfout1_0 = _m.select(
    F.col("row13.rejection_id").alias('rejection_id'),
    F.lit(context.source_table_name).alias('source_table'),
    F.col("row13.source_field").alias('source_field'),
    F.col("row13.root").alias('rejected_record'),
    F.col("row13.rejection_reason").alias('rejection_reason'),
    F.lit('customer master infinity data validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_12 (rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfcopyOfcopyOfout1_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (infinity_member_merged_table)
    df_row14 = by_position(read_sql(f"""
SELECT DISTINCT
  `application_number`
FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_member_merged_table
WHERE
  TRIM(`application_number`) <> ''
  AND (
    `upd_datetime_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR `creation_date_and_time` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['application_number'])
    df_row14 = talend_schema(df_row14, [('application_number', 'String')])
    df_row14 = java_trim(df_row14, ['application_number'])  # Talend trims these on read
    # --- tMap tMap_8
    _m = df_row14.alias('row14')
    df_out1 = _m.select(
    F.col("row14.application_number").alias('application_number'),
    getCurrentDate().alias('insert_datetime')
)
    # --- tPostgresqlOutput tDBOutput_13 (customer_master_infinity_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_out1.select(F.col("application_number").alias("application_number"), F.col("insert_datetime").alias("insert_datetime")), _t, 'INSERT', keys=['application_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_13_" + _k] = _v
    sj_tDBInput_8()  # SUBJOB_OK tDBInput_5 -> tDBInput_8

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (customer_master_infinity)
    # schema cur_mdm_master resolved at translation time from context.targetdbmainschema
    # schema log_db resolved at translation time from context.targetdblogschema
    run_sql(f"""
DELETE FROM `nivabupa_{env}_mdm_master_catalog`.nivabupa_mdm_master_curated.`{context.target_table_name}`
WHERE
  application_no IN (
    SELECT
      application_number
    FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
  )
""")
    sj_tDBInput_4()  # SUBJOB_OK tDBRow_1 -> tDBInput_4

def sj_tDBInput_8():
    """Talend subjob starting at tDBInput_8."""
    globalMap["__current_component"] = 'tDBInput_8'
    # --- tPostgresqlInput tDBInput_8 (customer_master_infinity_delta)
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row15 = by_position(read_sql(f"""
SELECT
  application_number,
  insert_datetime
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}`
"""), ['application_number', 'insert_datetime'])
    df_row15 = talend_schema(df_row15, [('application_number', 'String'), ('insert_datetime', 'Date')])
    # --- tPostgresqlOutput tDBOutput_16 (customer_master_infinity_delta)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.delta_table_name}"
    run_sql(f"DELETE FROM {_t}")
    _res = write_delta(df_row15.select(F.col("application_number").alias("application_number"), F.col("insert_datetime").alias("insert_datetime")), _t, 'INSERT', keys=['application_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_16_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tDBInput_8 -> tDBRow_1

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    # --- tPostgresqlConnection tDBConnection_2 (postgre_stg_logdb)
    # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBRow_2():
    """Talend subjob starting at tDBRow_2."""
    globalMap["__current_component"] = 'tDBRow_2'
    # --- tPostgresqlRow tDBRow_2
    # 3 statements, run in order
    run_sql(f"""
CREATE TABLE IF NOT EXISTS `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.customer_master_infinity_delta (
  application_number VARCHAR(100),
  insert_datetime TIMESTAMP
)
USING DELTA
""")
    # ALTER ... OWNER TO: Postgres permissions, nothing to do on Delta (UC grants)
    # /* Index: customer_master_infinity_delta_idx ...: Postgres performance only, nothing to do on Delta
    sj_tDBRow_3()  # COMPONENT_OK tDBRow_2 -> tDBRow_3

def sj_tDBRow_3():
    """Talend subjob starting at tDBRow_3."""
    globalMap["__current_component"] = 'tDBRow_3'
    # --- tPostgresqlRow tDBRow_3
    # 3 statements, run in order
    run_sql(f"""
CREATE TABLE IF NOT EXISTS `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.delta_table_name}` (
  application_number VARCHAR(100),
  insert_datetime TIMESTAMP
)
USING DELTA
""")
    # ALTER ... OWNER TO: Postgres permissions, nothing to do on Delta (UC grants)
    # /* Index: customer_master_infinity_delta_idx ...: Postgres performance only, nothing to do on Delta
    sj_tDBInput_5()  # COMPONENT_OK tDBRow_3 -> tDBInput_5

def sj_tLibraryLoad_1():
    """Talend subjob starting at tLibraryLoad_1."""
    globalMap["__current_component"] = 'tLibraryLoad_1'
    # --- tLibraryLoad tLibraryLoad_1
    # tLibraryLoad tLibraryLoad_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tLibraryLoad_2()  # COMPONENT_OK tLibraryLoad_1 -> tLibraryLoad_2

def sj_tLibraryLoad_2():
    """Talend subjob starting at tLibraryLoad_2."""
    globalMap["__current_component"] = 'tLibraryLoad_2'
    # --- tLibraryLoad tLibraryLoad_2
    # tLibraryLoad tLibraryLoad_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBConnection_1()  # COMPONENT_OK tLibraryLoad_2 -> tDBConnection_1

def sj_tDBOutput_14():
    """Talend subjob starting at tDBOutput_14."""
    globalMap["__current_component"] = 'tDBOutput_14'
    # --- tPostgresqlOutput tDBOutput_14 (customer_master_infinity_delta)
    # tPostgresqlOutput tDBOutput_14 is deactivated in Talend
    pass

def sj_tDBOutput_15():
    """Talend subjob starting at tDBOutput_15."""
    globalMap["__current_component"] = 'tDBOutput_15'
    # --- tPostgresqlOutput tDBOutput_15 (customer_master_infinity_delta)
    # tPostgresqlOutput tDBOutput_15 is deactivated in Talend
    pass


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, sj_tJava_6, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
