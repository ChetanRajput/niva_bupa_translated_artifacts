# Databricks notebook source
# Translated from Talend job application_product_infinity 1.8 (application_product_infinity/process/application_product_infinity_1.8.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'application_product_infinity'
CONTEXT_TYPES = {'load_from_date': 'String',
 'source_system': 'String',
 'source_table_name': 'String',
 'table_name': 'String',
 'target_table_name': 'String',
 'context_file_path': 'String',
 'dbclass': 'String',
 'last_load_date': 'String',
 'saltkey': 'String',
 'dayscount': 'Integer',
 'enddateload': 'String',
 'endtime': 'Date',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'incrementalload': 'Boolean',
 'source_system2': 'String',
 'sourcedbdatabase': 'String',
 'sourcedbmainschema': 'String',
 'sourcedbmainschema2': 'String',
 'startdateload': 'String',
 'starttime': 'Date',
 'targetdbdatabase': 'String',
 'targetdblogschema': 'String',
 'targetdbmainschema': 'String',
 'targetdbserver': 'String',
 'toemail': 'String',
 'max_rejection_id': 'Integer',
 'rejection_reason': 'String',
 'rejected_count': 'Integer',
 'config_file_path': 'String',
 'control_table': 'String',
 'ods_data_load_status_table': 'String',
 'error_logs_table': 'String',
 'hist_table_name': 'String',
 'rejected_records_table': 'String',
 'incremental_day_count': 'Integer',
 'incremental_end_datetime': 'String'}
CONTEXT_DEFAULTS = {'load_from_date': '1990-01-01 00:00:00',
 'source_system': 'INFINITY',
 'source_table_name': 'infinity_app_merged_tbl',
 'table_name': '',
 'target_table_name': 'application_product_infinity',
 'context_file_path': '',
 'dbclass': '',
 'last_load_date': '',
 'saltkey': '',
 'dayscount': None,
 'enddateload': '',
 'endtime': None,
 'fromemail': None,
 'fullload': None,
 'incrementalload': None,
 'source_system2': '',
 'sourcedbdatabase': 'postgres',
 'sourcedbmainschema': 'INFINITY',
 'sourcedbmainschema2': '',
 'startdateload': '',
 'starttime': None,
 'targetdbdatabase': 'postgres',
 'targetdblogschema': 'log_db',
 'targetdbmainschema': 'cur_sales',
 'targetdbserver': '172.23.119.186',
 'toemail': None,
 'max_rejection_id': None,
 'rejection_reason': '',
 'rejected_count': None,
 'config_file_path': '"/home/nivanewbi/context_application_product_infinity.txt"',
 'control_table': 'control_prod',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'error_logs_table': 'error_logs',
 'hist_table_name': '',
 'rejected_records_table': 'rejected_records',
 'incremental_day_count': '1',
 'incremental_end_datetime': ''}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.dbpassword = get_secret(dbutils, 'dbpassword', env)  # enable if a non-Delta source needs it
# context.secretkey = get_secret(dbutils, 'secretkey', env)  # enable if a non-Delta source needs it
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
    if context.incrementalload:  # RunIf tJava_2 -> tJava_8
        sj_tJava_8()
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
/* select max(last_load_date) as last_load_date from \"{context.targetdblogschema}\".\"{context.control_table}\" */
/* where \"job_name\" = '{jobName}' and \"table_name\" = '{context.target_table_name}' and \"status\" = 'success' */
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
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_4()  # COMPONENT_OK tJavaRow_2 -> tJava_4

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    pass  # Talend placeholder code
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_1 -> tFixedFlowInput_1
    sj_tJava_6()  # SUBJOB_OK tJava_1 -> tJava_6

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.target_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date),)] * int(1))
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
    df_row9 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.target_table_name, 'success', globalMap.get('recordCount'), globalMap.get('record_count_updated'), TalendDate.getCurrentDate(),)] * int(1))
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
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system2, context.target_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_7 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = globalMap.get('tDBOutput_3_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = 0

def sj_tSetGlobalVar_3():
    """Talend subjob starting at tSetGlobalVar_3."""
    globalMap["__current_component"] = 'tSetGlobalVar_3'
    # --- tSetGlobalVar tSetGlobalVar_3
    globalMap['recordCount'] = globalMap.get('tDBOutput_12_NB_LINE_INSERTED')
    globalMap['record_count_updated'] = globalMap.get('tDBOutput_12_NB_LINE_UPDATED')

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_7 -> tDBInput_3
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_7 -> tSetGlobalVar_2

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_8 -> tDBInput_2
    sj_tSetGlobalVar_3()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_3

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tDBInput_4()  # COMPONENT_OK tJava_9 -> tDBInput_4
    sj_tJava_1()  # SUBJOB_OK tJava_9 -> tJava_1

def sj_tDBInput_4():
    """Talend subjob starting at tDBInput_4."""
    globalMap["__current_component"] = 'tDBInput_4'
    # --- tPostgresqlInput tDBInput_4 (stg_tb_fl)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row7 = by_position(read_sql(f"""
SELECT
  MAX(`upd_datetime_src`) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}` /* where \"source_application\" LIKE 'INFINITY%' */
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
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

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
    context.incrementalload = True
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_9_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_15_NB_LINE_INSERTED'] = int('0')
    context.max_rejection_id = 0
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tLibraryLoad_1()  # COMPONENT_OK tJava_10 -> tLibraryLoad_1
    sj_tJava_3()  # SUBJOB_OK tJava_10 -> tJava_3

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

def sj_tDBConnection_4():
    """Talend subjob starting at tDBConnection_4."""
    globalMap["__current_component"] = 'tDBConnection_4'
    # --- tPostgresqlConnection tDBConnection_4 (log_db)
    # tPostgresqlConnection tDBConnection_4: nothing to do on Databricks (Delta, no connections)
    pass
    # SUBJOB_OK -> tDBInput_5 is deactivated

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

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    globalMap['message_src'] = jconcat('Source DB connectivity failed for : ', context.dbclass)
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

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (infinity_app_merged_tbl)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row15 = by_position(read_sql(f"""
SELECT
  `application_id`,
  `application_number`,
  `plan_id`,
  product_desc,
  policy_tenure,
  si_mandate,
  mandate_type,
  product_code,
  mandate_flag,
  contract_number,
  loan_agreement_nolosno,
  `remarks`,
  loan_amount,
  loan_tenure,
  `loan_type`,
  `lead_id`,
  `lead_ownerid`,
  `create_datetime_src`,
  `upd_datetime_src`,
  `replicationdatetime`,
  `contract_description`,
  name_of_the_product,
  proposor_age,
  family_combination,
  `partner_code`,
  gcc_suminsured,
  ghi_suminsured,
  gpa_suminsured
FROM (
  SELECT
    app.`application_id` AS `application_id`,
    app.`application_number` AS `application_number`,
    app.`plan_id` AS `plan_id`,
    app.`product_description` AS product_desc,
    CAST(app.`policy_tenure` AS STRING) AS policy_tenure,
    CAST(app.`si_flag` AS STRING) AS si_mandate,
    CAST(app.`is_renewal_signup` AS STRING) AS mandate_type,
    CAST(app.`product_code` AS STRING) AS product_code,
    app.`is_future_directdebit_auth` AS mandate_flag,
    app.`cont_no` AS contract_number,
    app.`loan_account_number` AS loan_agreement_nolosno,
    app.`remarks` AS `remarks`,
    COALESCE(CAST(NULLIF(app.`loan_amount`, '') AS DECIMAL), 0) AS loan_amount,
    COALESCE(CAST(NULLIF(app.`loan_tenure`, '') AS DECIMAL), 0) AS loan_tenure,
    app.`loan_type` AS `loan_type`,
    app.`lead_id` AS `lead_id`,
    app.`lead_ownerid` AS `lead_ownerid`,
    app.`create_datetime_src` AS `create_datetime_src`,
    app.`upd_datetime_src` AS `upd_datetime_src`,
    app.`replicationdatetime` AS `replicationdatetime`,
    app.`contract_description` AS `contract_description`,
    app.`plan_description` AS name_of_the_product,
    CAST((
      CASE
        WHEN CURRENT_DATE >= mem.`dob`
        THEN YEAR(CURRENT_DATE) - YEAR(mem.`dob`) - CASE
          WHEN DATE_FORMAT(CURRENT_DATE, 'MMddHHmmss') < DATE_FORMAT(mem.`dob`, 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(mem.`dob`) - YEAR(CURRENT_DATE) - CASE
            WHEN DATE_FORMAT(mem.`dob`, 'MMddHHmmss') < DATE_FORMAT(CURRENT_DATE, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) AS proposor_age,
    CASE
      WHEN COALESCE(CAST(app.`childcount` AS INT), 0) > 0
      THEN COALESCE(app.`adultcount`, '0') || 'A ' || COALESCE(app.`childcount`, '0') || 'C'
      ELSE COALESCE(app.`adultcount`, '0') || 'A'
    END AS family_combination,
    app.`partner_code` AS `partner_code`,
    app.gcc_suminsured AS gcc_suminsured,
    app.ghi_suminsured AS ghi_suminsured,
    app.gpa_suminsured AS gpa_suminsured,
    ROW_NUMBER() OVER (
      PARTITION BY app.`application_number`
      ORDER BY app.`application_number` NULLS LAST, app.`create_datetime_src` DESC NULLS FIRST
    ) AS _row_number
  FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl AS app
  LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_member_merged_table AS mem
    ON app.`application_number` = mem.`application_number`
    AND mem.`relationship` = 'SELF'
    AND mem.`is_proposer` = 't'
  WHERE
    CAST(app.create_datetime_src AS DATE) >= '2020-04-01'
    AND app.`application_number` IS NOT NULL
) AS _t
WHERE
  _row_number = 1
"""), ['application_id', 'application_number', 'plan_id', 'product_desc', 'policy_tenure', 'si_mandate', 'mandate_type', 'product_code', 'mandate_flag', 'contract_number', 'loan_agreement_nolosno', 'remarks', 'loan_amount', 'loan_tenure', 'loan_type', 'lead_id', 'lead_ownerid', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'contract_description', 'name_of_the_product', 'proposor_age', 'family_combination', 'partner_code', 'gcc_suminsured', 'ghi_suminsured', 'gpa_suminsured'])
    df_row15 = talend_schema(df_row15, [('application_id', 'String'), ('application_number', 'String'), ('plan_id', 'String'), ('product_desc', 'String'), ('policy_tenure', 'String'), ('si_mandate', 'String'), ('mandate_type', 'String'), ('product_code', 'String'), ('mandate_flag', 'String'), ('contract_number', 'String'), ('loan_agreement_nolosno', 'String'), ('remarks', 'String'), ('loan_amount', 'BigDecimal'), ('loan_tenure', 'BigDecimal'), ('loan_type', 'String'), ('lead_id', 'String'), ('lead_ownerid', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('contract_description', 'String'), ('name_of_the_product', 'String'), ('proposor_age', 'Integer'), ('family_combination', 'String'), ('partner_code', 'String'), ('gcc_suminsured', 'BigDecimal'), ('ghi_suminsured', 'BigDecimal'), ('gpa_suminsured', 'BigDecimal')])
    # --- tMap tMap_1
    _m = df_row15.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row15')
    _m = _m.withColumn("__var_application_number_flag", F.when(ISNULL(F.col("row15.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_contract_number_flag", F.when(ISNULL(F.col("row15.contract_number")), F.lit(True)).otherwise(F.when(F.col("row15.contract_number").rlike("^(?:" + '\\d+' + ")$"), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_application_number_msg", F.when((F.col("__var_application_number_flag") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_contract_number_msg", F.when((F.col("__var_contract_number_flag") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((F.col("__var_application_number_flag") == F.lit(True)) & (F.col("__var_contract_number_flag") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_number_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_contract_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_contract_number_msg"), F.lit(' invalid format')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_application_number_msg")), F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_application_number_msg"))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    _m = _m.withColumn("__var_source_application", concat_java(F.lit('INFINITY '), F.when(((F.col("row15.partner_code").isNull() | (F.col("row15.partner_code") == F.lit(''))) | (F.length(TRIM(F.col("row15.partner_code"))) == F.lit(0))), F.lit('NA')).otherwise(F.col("row15.partner_code"))))
    df_output = _m.filter(((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False))) | (F.col("__var_contract_number_flag") == F.lit(True)))).select(
    F.when(ISNULL(F.col("row15.application_id")), F.lit('NA')).otherwise(F.col("row15.application_id")).alias('application_id'),
    F.col("row15.plan_id").alias('plan_id'),
    F.col("row15.name_of_the_product").alias('name_of_the_product'),
    F.lit(None).alias('dm_rider'),
    F.col("row15.product_desc").alias('product_desc'),
    F.lit(None).alias('room_rent'),
    F.lit(None).alias('product_genre'),
    F.lit(None).alias('payment_frequency'),
    F.col("row15.policy_tenure").alias('policy_tenure'),
    F.lit(None).alias('tiered_network_type'),
    F.lit(None).alias('ped_flag'),
    F.col("row15.proposor_age").alias('proposor_age'),
    F.col("row15.si_mandate").alias('si_mandate'),
    F.col("row15.mandate_type").alias('mandate_type'),
    F.lit(None).alias('eldest_member_age'),
    F.col("row15.product_code").alias('product_code'),
    F.lit(None).alias('individual_sum_insured'),
    F.lit(None).alias('floater_sum_insured'),
    UPCASE(F.col("__var_source_application")).alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('previous_policy_no'),
    F.col("row15.create_datetime_src").alias('create_datetime_src'),
    F.col("row15.upd_datetime_src").alias('upd_datetime_src'),
    F.lit(None).alias('policy_start_date'),
    F.col("row15.contract_description").alias('contract_description'),
    F.when(((ISNULL(F.col("row15.contract_number")) | (F.length(TRIM(F.col("row15.contract_number"))) == F.lit(0))) | (F.col("row15.contract_number") == F.lit(''))), F.lit(None)).otherwise(TRIM(F.col("row15.contract_number")).cast("int")).alias('contract_number'),
    F.lit(None).alias('gold_loan_rs'),
    F.lit(None).alias('gold_loan_schema_code'),
    F.col("row15.loan_agreement_nolosno").alias('loan_agreement_nolosno'),
    F.lit(None).alias('loan_disbursal_date'),
    F.col("row15.remarks").alias('remarks'),
    F.col("row15.replicationdatetime").alias('replicationdatetime'),
    F.col("row15.mandate_flag").alias('mandate_flag'),
    F.when(ISNULL(F.col("row15.application_number")), F.lit('NA')).otherwise(F.col("row15.application_number")).alias('application_number'),
    F.lit(None).alias('productype'),
    F.lit(None).alias('member_si'),
    F.col("row15.loan_amount").alias('loan_amount'),
    F.col("row15.loan_tenure").alias('loan_tenure'),
    F.col("row15.loan_type").alias('loan_type'),
    F.col("row15.lead_id").alias('lead_id'),
    F.col("row15.lead_ownerid").alias('lead_ownerid'),
    F.col("row15.family_combination").alias('family_combination'),
    F.col("row15.gcc_suminsured").alias('gcc_suminsured'),
    F.col("row15.ghi_suminsured").alias('ghi_suminsured'),
    F.col("row15.gpa_suminsured").alias('gpa_suminsured')
)
    df_mandatory_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row15.application_number").alias('application_number'),
    F.col("row15.application_id").alias('application_id')
)
    df_invalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row15.application_number").alias('application_number'),
    F.col("row15.application_id").alias('application_id')
)
    # --- tWriteJSONField tWriteJSONField_1
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row1 = write_json_field(df_mandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('application_id', 'application_id', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_3
    _m = df_row1.alias('row1')
    df_copyOfout3 = _m.select(
    F.col("row1.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row1.source_field").alias('source_field'),
    F.col("row1.root").alias('rejected_record'),
    F.col("row1.rejection_reason").alias('rejection_reason'),
    F.lit('application_product_infinity_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_1 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfout3.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_3 (application_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_output.select(F.col("application_id").alias("application_id"), F.col("plan_id").alias("plan_id"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("dm_rider").alias("dm_rider"), F.col("product_desc").alias("product_desc"), F.col("room_rent").alias("room_rent"), F.col("product_genre").alias("product_genre"), F.col("payment_frequency").alias("payment_frequency"), F.col("policy_tenure").alias("policy_tenure"), F.col("tiered_network_type").alias("tiered_network_type"), F.col("ped_flag").alias("ped_flag"), F.col("proposor_age").alias("proposor_age"), F.col("si_mandate").alias("si_mandate"), F.col("mandate_type").alias("mandate_type"), F.col("eldest_member_age").alias("eldest_member_age"), F.col("product_code").alias("product_code"), F.col("individual_sum_insured").alias("individual_sum_insured"), F.col("floater_sum_insured").alias("floater_sum_insured"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("previous_policy_no").alias("previous_policy_no"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("policy_start_date").alias("policy_start_date"), F.col("contract_description").alias("contract_description"), F.col("contract_number").alias("contract_number"), F.col("gold_loan_rs").alias("gold_loan_rs"), F.col("gold_loan_schema_code").alias("gold_loan_schema_code"), F.col("loan_agreement_nolosno").alias("loan_agreement_nolosno"), F.col("loan_disbursal_date").alias("loan_disbursal_date"), F.col("remarks").alias("remarks"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("mandate_flag").alias("mandate_flag"), F.col("application_number").alias("application_number"), F.col("productype").alias("productype"), F.col("member_si").alias("member_si"), F.col("loan_amount").alias("loan_amount"), F.col("loan_tenure").alias("loan_tenure"), F.col("loan_type").alias("loan_type"), F.col("lead_id").alias("lead_id"), F.col("lead_ownerid").alias("lead_ownerid"), F.col("family_combination").alias("family_combination"), F.col("gcc_suminsured").alias("gcc_suminsured"), F.col("ghi_suminsured").alias("ghi_suminsured"), F.col("gpa_suminsured").alias("gpa_suminsured")), _t, 'INSERT', keys=['application_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_2
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row2 = write_json_field(df_invalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('application_id', 'application_id', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_4
    _m = df_row2.alias('row2')
    df_copyOfcopyOfout3 = _m.select(
    F.col("row2.rejection_id").alias('rejection_id'),
    F.lit('app_merge_table').alias('source_table'),
    F.col("row2.source_field").alias('source_field'),
    F.col("row2.root").alias('rejected_record'),
    F.col("row2.rejection_reason").alias('rejection_reason'),
    F.lit('application_product_infinity_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_9 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfout3.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (log_db)
    # tPostgresqlInput tDBInput_5 is deactivated in Talend
    # --- tJavaRow tJavaRow_4 (max_rejection_id)
    # tJavaRow tJavaRow_4 is deactivated in Talend
    pass

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (infinity_app_merged_tbl)
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    # schema INFINITY resolved at translation time from context.sourcedbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  `application_id`,
  `application_number`,
  `plan_id`,
  product_desc,
  policy_tenure,
  si_mandate,
  mandate_type,
  product_code,
  mandate_flag,
  contract_number,
  loan_agreement_nolosno,
  `remarks`,
  loan_amount,
  loan_tenure,
  `loan_type`,
  `lead_id`,
  `lead_ownerid`,
  `create_datetime_src`,
  `upd_datetime_src`,
  `replicationdatetime`,
  `contract_description`,
  name_of_the_product,
  proposor_age,
  family_combination,
  `partner_code`,
  gcc_suminsured,
  ghi_suminsured,
  gpa_suminsured
FROM (
  SELECT
    app.`application_id` AS `application_id`,
    app.`application_number` AS `application_number`,
    app.`plan_id` AS `plan_id`,
    app.`product_description` AS product_desc,
    CAST(app.`policy_tenure` AS STRING) AS policy_tenure,
    CAST(app.`si_flag` AS STRING) AS si_mandate,
    CAST(app.`is_renewal_signup` AS STRING) AS mandate_type,
    CAST(app.`product_code` AS STRING) AS product_code,
    app.`is_future_directdebit_auth` AS mandate_flag,
    app.`cont_no` AS contract_number,
    app.`loan_account_number` AS loan_agreement_nolosno,
    app.`remarks` AS `remarks`,
    COALESCE(CAST(NULLIF(app.`loan_amount`, '') AS DECIMAL), 0) AS loan_amount,
    COALESCE(CAST(NULLIF(app.`loan_tenure`, '') AS DECIMAL), 0) AS loan_tenure,
    app.`loan_type` AS `loan_type`,
    app.`lead_id` AS `lead_id`,
    app.`lead_ownerid` AS `lead_ownerid`,
    app.`create_datetime_src` AS `create_datetime_src`,
    app.`upd_datetime_src` AS `upd_datetime_src`,
    app.`replicationdatetime` AS `replicationdatetime`,
    app.`contract_description` AS `contract_description`,
    app.`plan_description` AS name_of_the_product,
    CAST((
      CASE
        WHEN CURRENT_DATE >= mem.`dob`
        THEN YEAR(CURRENT_DATE) - YEAR(mem.`dob`) - CASE
          WHEN DATE_FORMAT(CURRENT_DATE, 'MMddHHmmss') < DATE_FORMAT(mem.`dob`, 'MMddHHmmss')
          THEN 1
          ELSE 0
        END
        ELSE -(
          YEAR(mem.`dob`) - YEAR(CURRENT_DATE) - CASE
            WHEN DATE_FORMAT(mem.`dob`, 'MMddHHmmss') < DATE_FORMAT(CURRENT_DATE, 'MMddHHmmss')
            THEN 1
            ELSE 0
          END
        )
      END
    ) AS INT) AS proposor_age,
    CASE
      WHEN COALESCE(CAST(app.`childcount` AS INT), 0) > 0
      THEN COALESCE(app.`adultcount`, '0') || 'A ' || COALESCE(app.`childcount`, '0') || 'C'
      ELSE COALESCE(app.`adultcount`, '0') || 'A'
    END AS family_combination,
    app.`partner_code` AS `partner_code`,
    app.gcc_suminsured AS gcc_suminsured,
    app.ghi_suminsured AS ghi_suminsured,
    app.gpa_suminsured AS gpa_suminsured,
    ROW_NUMBER() OVER (
      PARTITION BY app.`application_number`
      ORDER BY app.`application_number` NULLS LAST, app.`create_datetime_src` DESC NULLS FIRST
    ) AS _row_number
  FROM `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_app_merged_tbl AS app
  LEFT JOIN `nivabupa_{env}_infinity_catalog`.nivabupa_infinity_raw.infinity_member_merged_table AS mem
    ON app.`application_number` = mem.`application_number`
    AND mem.`relationship` = 'SELF'
    AND mem.`is_proposer` = 't'
  WHERE
    app.`application_number` IS NOT NULL
    AND (
      app.`upd_datetime_src` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR app.`replicationdatetime` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
      OR app.`creation_date_and_time` BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    )
) AS _t
WHERE
  _row_number = 1
"""), ['application_id', 'application_number', 'plan_id', 'product_desc', 'policy_tenure', 'si_mandate', 'mandate_type', 'product_code', 'mandate_flag', 'contract_number', 'loan_agreement_nolosno', 'remarks', 'loan_amount', 'loan_tenure', 'loan_type', 'lead_id', 'lead_ownerid', 'create_datetime_src', 'upd_datetime_src', 'replicationdatetime', 'contract_description', 'name_of_the_product', 'proposor_age', 'family_combination', 'partner_code', 'gcc_suminsured', 'ghi_suminsured', 'gpa_suminsured'])
    df_row8 = talend_schema(df_row8, [('application_id', 'String'), ('application_number', 'String'), ('plan_id', 'String'), ('product_desc', 'String'), ('policy_tenure', 'String'), ('si_mandate', 'String'), ('mandate_type', 'String'), ('product_code', 'String'), ('mandate_flag', 'String'), ('contract_number', 'String'), ('loan_agreement_nolosno', 'String'), ('remarks', 'String'), ('loan_amount', 'BigDecimal'), ('loan_tenure', 'BigDecimal'), ('loan_type', 'String'), ('lead_id', 'String'), ('lead_ownerid', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('replicationdatetime', 'Date'), ('contract_description', 'String'), ('name_of_the_product', 'String'), ('proposor_age', 'Integer'), ('family_combination', 'String'), ('partner_code', 'String'), ('gcc_suminsured', 'BigDecimal'), ('ghi_suminsured', 'BigDecimal'), ('gpa_suminsured', 'BigDecimal')])
    # --- tMap tMap_5
    _m = df_row8.withColumn("__flow_order", F.monotonically_increasing_id()).alias('row8')
    _m = _m.withColumn("__var_application_number_flag", F.when(ISNULL(F.col("row8.application_number")), F.lit(False)).otherwise(F.lit(True)))
    _m = _m.withColumn("__var_contract_number_flag", F.when(ISNULL(F.col("row8.contract_number")), F.lit(True)).otherwise(F.when(F.col("row8.contract_number").rlike("^(?:" + '\\d+' + ")$"), F.lit(True)).otherwise(F.lit(False))))
    _m = _m.withColumn("__var_application_number_msg", F.when((F.col("__var_application_number_flag") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_contract_number_msg", F.when((F.col("__var_contract_number_flag") == F.lit(False)), F.lit('application_number')).otherwise(F.lit('')))
    _m = _m.withColumn("__var_identifier", F.when(((F.col("__var_application_number_flag") == F.lit(True)) & (F.col("__var_contract_number_flag") == F.lit(True))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_rejection_reason", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_application_number_msg"), F.lit(' is null')), F.lit(' ; '))), F.when((F.col("__var_contract_number_msg") == F.lit('')), F.lit('')).otherwise(concat_java(concat_java(F.col("__var_contract_number_msg"), F.lit(' invalid format')), F.lit(' ; ')))))
    _m = _m.withColumn("__var_flag", F.when((F.col("__var_rejection_reason").contains(F.lit('is null')) & (~F.col("__var_rejection_reason").contains(F.lit('invalid format')))), F.lit(True)).otherwise(F.lit(False)))
    _m = _m.withColumn("__var_source_field", concat_java(F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_application_number_msg")), F.when((F.col("__var_application_number_msg") == F.lit('')), F.lit('')).otherwise(F.col("__var_application_number_msg"))))
    _m = sequence_when(_m, "__var_rejection_id", 's1', (context.max_rejection_id + 1), 1, (F.col("__var_identifier") == F.lit(False)), F.lit(0))  # Numeric.sequence, row by row
    _m = _m.withColumn("__var_source_application", concat_java(F.lit('INFINITY '), F.when(((F.col("row8.partner_code").isNull() | (F.col("row8.partner_code") == F.lit(''))) | (F.length(TRIM(F.col("row8.partner_code"))) == F.lit(0))), F.lit('NA')).otherwise(F.col("row8.partner_code"))))
    df_copyOfoutput = _m.filter(((F.col("__var_identifier") | (F.col("__var_flag") == F.lit(False))) | (F.col("__var_contract_number_flag") == F.lit(True)))).select(
    F.when(ISNULL(F.col("row8.application_id")), F.lit('NA')).otherwise(F.col("row8.application_id")).alias('application_id'),
    F.col("row8.plan_id").alias('plan_id'),
    F.col("row8.name_of_the_product").alias('name_of_the_product'),
    F.lit(None).alias('dm_rider'),
    F.col("row8.product_desc").alias('product_desc'),
    F.lit(None).alias('room_rent'),
    F.lit(None).alias('product_genre'),
    F.lit(None).alias('payment_frequency'),
    F.col("row8.policy_tenure").alias('policy_tenure'),
    F.lit(None).alias('tiered_network_type'),
    F.lit(None).alias('ped_flag'),
    F.col("row8.proposor_age").alias('proposor_age'),
    F.col("row8.si_mandate").alias('si_mandate'),
    F.col("row8.mandate_type").alias('mandate_type'),
    F.lit(None).alias('eldest_member_age'),
    F.col("row8.product_code").alias('product_code'),
    F.lit(None).alias('individual_sum_insured'),
    F.lit(None).alias('floater_sum_insured'),
    UPCASE(F.col("__var_source_application")).alias('source_application'),
    F.lit('N').alias('deletion_status'),
    getCurrentDate().alias('creation_date_and_time'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.lit(None).alias('previous_policy_no'),
    F.col("row8.create_datetime_src").alias('create_datetime_src'),
    F.col("row8.upd_datetime_src").alias('upd_datetime_src'),
    F.lit(None).alias('policy_start_date'),
    F.col("row8.contract_description").alias('contract_description'),
    F.when(((ISNULL(F.col("row8.contract_number")) | (F.length(TRIM(F.col("row8.contract_number"))) == F.lit(0))) | (F.col("row8.contract_number") == F.lit(''))), F.lit(None)).otherwise(TRIM(F.col("row8.contract_number")).cast("int")).alias('contract_number'),
    F.lit(None).alias('gold_loan_rs'),
    F.lit(None).alias('gold_loan_schema_code'),
    F.col("row8.loan_agreement_nolosno").alias('loan_agreement_nolosno'),
    F.lit(None).alias('loan_disbursal_date'),
    F.col("row8.remarks").alias('remarks'),
    F.col("row8.replicationdatetime").alias('replicationdatetime'),
    F.col("row8.mandate_flag").alias('mandate_flag'),
    F.when(ISNULL(F.col("row8.application_number")), F.lit('NA')).otherwise(F.col("row8.application_number")).alias('application_number'),
    F.lit(None).alias('productype'),
    F.lit(None).alias('member_si'),
    F.col("row8.loan_amount").alias('loan_amount'),
    F.col("row8.loan_tenure").alias('loan_tenure'),
    F.col("row8.loan_type").alias('loan_type'),
    F.col("row8.lead_id").alias('lead_id'),
    F.col("row8.lead_ownerid").alias('lead_ownerid'),
    F.col("row8.family_combination").alias('family_combination'),
    F.col("row8.gcc_suminsured").alias('gcc_suminsured'),
    F.col("row8.ghi_suminsured").alias('ghi_suminsured'),
    F.col("row8.gpa_suminsured").alias('gpa_suminsured')
)
    df_copyOfmandatory_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(True)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row8.application_number").alias('application_number'),
    F.col("row8.application_id").alias('application_id')
)
    df_copyOfinvalid_rejected = _m.filter(((~F.col("__var_identifier")) & (F.col("__var_flag") == F.lit(False)))).select(
    F.col("__var_rejection_reason").alias('rejection_reason'),
    F.col("__var_source_field").alias('source_field'),
    F.col("__var_rejection_id").alias('rejection_id'),
    F.col("row8.application_number").alias('application_number'),
    F.col("row8.application_id").alias('application_id')
)
    # --- tWriteJSONField tWriteJSONField_3
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row11 = write_json_field(df_copyOfmandatory_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('application_id', 'application_id', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_6
    _m = df_row11.alias('row11')
    df_copyOfcopyOfout3_0 = _m.select(
    F.col("row11.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row11.source_field").alias('source_field'),
    F.col("row11.root").alias('rejected_record'),
    F.col("row11.rejection_reason").alias('rejection_reason'),
    F.lit('application_product_infinity_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_10 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfout3_0.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_10_" + _k] = _v
    # --- tWriteJSONField tWriteJSONField_4
    # verify: JSON value typing / null quoting against Talend output (QUOTE_NULL_VALUES=true)
    df_row12 = write_json_field(df_copyOfinvalid_rejected, 'root', root_tag='rootTag', remove_root=True, elements=[('application_number', 'application_number', True), ('application_id', 'application_id', False)], groups=[('rejection_reason', 'rejection_reason'), ('source_field', 'source_field'), ('rejection_id', 'rejection_id')]).select(['root', 'rejection_reason', 'source_field', 'rejection_id'])
    # --- tMap tMap_7
    _m = df_row12.alias('row12')
    df_copyOfcopyOfcopyOfout3 = _m.select(
    F.col("row12.rejection_id").alias('rejection_id'),
    F.lit('employee_master_stg').alias('source_table'),
    F.col("row12.source_field").alias('source_field'),
    F.col("row12.root").alias('rejected_record'),
    F.col("row12.rejection_reason").alias('rejection_reason'),
    F.lit('application_product_infinity_data_validation').alias('task_name'),
    getCurrentDate().alias('insert_datetime'),
    F.lit(jobName).alias('processed_by')
)
    # --- tPostgresqlOutput tDBOutput_11 (mandatory_rejected_records)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.rejected_records_table}"
    _res = write_delta(df_copyOfcopyOfcopyOfout3.select(F.col("rejection_id").alias("rejection_id"), F.col("source_table").alias("source_table"), F.col("source_field").alias("source_field"), F.col("rejected_record").alias("rejected_record"), F.col("rejection_reason").alias("rejection_reason"), F.col("task_name").alias("task_name"), F.col("insert_datetime").alias("insert_datetime"), F.col("processed_by").alias("processed_by")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_11_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_12 (application_product)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfoutput.select(F.col("application_id").alias("application_id"), F.col("plan_id").alias("plan_id"), F.col("name_of_the_product").alias("name_of_the_product"), F.col("dm_rider").alias("dm_rider"), F.col("product_desc").alias("product_desc"), F.col("room_rent").alias("room_rent"), F.col("product_genre").alias("product_genre"), F.col("payment_frequency").alias("payment_frequency"), F.col("policy_tenure").alias("policy_tenure"), F.col("tiered_network_type").alias("tiered_network_type"), F.col("ped_flag").alias("ped_flag"), F.col("proposor_age").alias("proposor_age"), F.col("si_mandate").alias("si_mandate"), F.col("mandate_type").alias("mandate_type"), F.col("eldest_member_age").alias("eldest_member_age"), F.col("product_code").alias("product_code"), F.col("individual_sum_insured").alias("individual_sum_insured"), F.col("floater_sum_insured").alias("floater_sum_insured"), F.col("source_application").alias("source_application"), F.col("deletion_status").alias("deletion_status"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("previous_policy_no").alias("previous_policy_no"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src"), F.col("policy_start_date").alias("policy_start_date"), F.col("contract_description").alias("contract_description"), F.col("contract_number").alias("contract_number"), F.col("gold_loan_rs").alias("gold_loan_rs"), F.col("gold_loan_schema_code").alias("gold_loan_schema_code"), F.col("loan_agreement_nolosno").alias("loan_agreement_nolosno"), F.col("loan_disbursal_date").alias("loan_disbursal_date"), F.col("remarks").alias("remarks"), F.col("replicationdatetime").alias("replicationdatetime"), F.col("mandate_flag").alias("mandate_flag"), F.col("application_number").alias("application_number"), F.col("productype").alias("productype"), F.col("member_si").alias("member_si"), F.col("loan_amount").alias("loan_amount"), F.col("loan_tenure").alias("loan_tenure"), F.col("loan_type").alias("loan_type"), F.col("lead_id").alias("lead_id"), F.col("lead_ownerid").alias("lead_ownerid"), F.col("family_combination").alias("family_combination"), F.col("gcc_suminsured").alias("gcc_suminsured"), F.col("ghi_suminsured").alias("ghi_suminsured"), F.col("gpa_suminsured").alias("gpa_suminsured")), _t, 'UPDATE_OR_INSERT', keys=['application_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_12_" + _k] = _v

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
